"""故障模拟：同一请求重试、回收器晚到、崩溃后恢复对账。"""

import os
import random

import pytest

from storage_reservation import (
    InvalidState,
    NoSpace,
    QuotaExceeded,
    RequestConflict,
    ReservationClosed,
    ReservationExhausted,
    WriteConflict,
)
from conftest import BLOCK, FakeClock, SimulatedCrash, data_for


class TestCrashRecovery:
    def test_persisted_blocks_adopted_on_restart(self, make_node, tmp_path):
        """崩溃发生在块已 fsync、账本未提交之间：数据其实已持久化，恢复时收养进账。"""
        path = tmp_path / "node"
        hooks = {}
        node = make_node(path, hooks=hooks)
        info = node.reserve("A", "upload-1", 8 * BLOCK)
        node.write(info.res_id, 1, data_for("part-1", 2 * BLOCK))
        payload = data_for("part-2", 3 * BLOCK)

        def boom(**_kw):
            raise SimulatedCrash

        hooks["after_blocks_before_ledger"] = boom
        with pytest.raises(SimulatedCrash):
            node.write(info.res_id, 2, payload)
        del node  # 进程崩溃：不做任何清理

        node = make_node(path)  # 重启恢复
        node.verify_against_disk()
        r = node.reservation(info.res_id)
        # 崩溃前落盘的 3 块被收养：账面与盘面一致
        assert r.committed_blocks == 5
        assert r.committed_bytes == 5 * BLOCK

        # 同一请求重试：命中已收养的块，不重复分配
        retry = node.write(info.res_id, 2, payload)
        assert retry.deduped and retry.nbytes == 3 * BLOCK
        assert node.stats().committed_blocks == 5

        node.seal(info.res_id)
        s = node.stats()
        assert (s.committed_blocks, s.reserved_blocks, s.free_blocks) == (5, 0, 11)
        node.verify_against_disk()

    def test_torn_ledger_tail_truncated(self, make_node, tmp_path):
        path = tmp_path / "node"
        node = make_node(path)
        info = node.reserve("A", "r", 4 * BLOCK)
        node.write(info.res_id, 1, data_for("x", BLOCK))
        node.close()
        # 模拟崩溃撕裂：账本尾部多出半条记录
        with open(path / "ledger.jsonl", "ab") as f:
            f.write(b'{"op": "commit", "res": "partial-json-without-newline')
        node = make_node(path)
        node.verify_against_disk()
        assert node.stats().committed_blocks == 1
        # 恢复后账本可继续追加，撕裂记录不会复活
        node.write(info.res_id, 2, data_for("y", BLOCK))
        node = make_node(path)
        assert node.stats().committed_blocks == 2
        node.verify_against_disk()

    def test_corrupt_block_file_reclaimed(self, make_node, tmp_path):
        path = tmp_path / "node"
        node = make_node(path)
        info = node.reserve("A", "r", 4 * BLOCK)
        node.write(info.res_id, 1, data_for("x", 2 * BLOCK))
        node.close()
        # 盘上混进一个损坏块文件（半块、乱码）
        with open(path / "blocks" / "0000000f.blk", "wb") as f:
            f.write(b"\xde\xad\xbe")
        node = make_node(path)
        node.verify_against_disk()
        # 损坏块被回收，不进账；预留 4 块中 2 块已提交、2 块仍 held
        s = node.stats()
        assert (s.committed_blocks, s.reserved_blocks, s.free_blocks) == (2, 2, 12)
        assert not (path / "blocks" / "0000000f.blk").exists()

    def test_orphan_block_of_unknown_reservation_reclaimed(self, make_node, tmp_path):
        path = tmp_path / "node"
        node = make_node(path)
        node.close()
        # 手工伪造一个归属未知预留的完整块
        from storage_reservation.blockstore import BlockStore

        bs = BlockStore(str(path / "blocks"), BLOCK)
        bs.write(9, {"res": "ghost", "tenant": "A", "seq": 1, "sha": "x",
                     "idx": 0, "cnt": 1, "len": BLOCK}, data_for("ghost", BLOCK))
        node = make_node(path)
        node.verify_against_disk()
        assert node.stats().free_blocks == 16  # 无主孤儿块被回收，账面不记

    def test_partial_orphan_group_reclaimed(self, make_node, tmp_path):
        """一次写 3 块只落盘 2 块就崩溃：残缺组整体回收，重试重新分配。"""
        path = tmp_path / "node"
        hooks = {}
        node = make_node(path, hooks=hooks)
        info = node.reserve("A", "r", 8 * BLOCK)
        payload = data_for("p", 3 * BLOCK)

        # 让第二块落盘后崩溃：通过钩子数块文件实现
        original_write = node.blocks.write
        calls = {"n": 0}

        def flaky_write(bid, header, payload_):
            nonlocal original_write
            if calls["n"] == 1:
                calls["n"] += 1
                raise SimulatedCrash  # 第 2 块没落盘
            calls["n"] += 1
            return original_write(bid, header, payload_)

        node.blocks.write = flaky_write
        with pytest.raises(SimulatedCrash):
            node.write(info.res_id, 1, payload)
        del node

        node = make_node(path)
        node.verify_against_disk()
        assert node.stats().committed_blocks == 0  # 残缺组未收养
        retry = node.write(info.res_id, 1, payload)  # 重试重新分配 3 块
        assert not retry.deduped
        assert node.stats().committed_blocks == 3
        node.verify_against_disk()


class TestLateReclaimer:
    def test_reclaimer_recomputes_release_at_apply_time(self, make_node, tmp_path):
        """回收器晚到：快照后客户端又写入并持久化，释放量按应用时重算。"""
        path = tmp_path / "node"
        clock = FakeClock()
        hooks = {}
        node = make_node(path, clock=clock, hooks=hooks)
        info = node.reserve("A", "r", 10 * BLOCK, ttl=5)
        node.write(info.res_id, 1, data_for("p1", 3 * BLOCK))  # 已提交 3，未写 7
        clock.advance(10)  # 租约过期

        def late_client_write(snapshot, **_kw):
            # 回收器拍完快照（未写 7）后，客户端的重试写入又落盘 2 块
            node.write(info.res_id, 2, data_for("p2", 2 * BLOCK))

        hooks["reclaim_after_snapshot"] = late_client_write
        reports = node.reclaim_expired()

        assert len(reports) == 1
        rep = reports[0]
        assert rep.snapshot_unwritten_blocks == 7  # 决策时看到的（已过期）
        assert rep.released_blocks == 5            # 应用时重算：只释放仍未写的 5
        assert rep.kept_blocks == 5                # 已持久化的 5 块保留

        s = node.stats()
        assert (s.committed_blocks, s.reserved_blocks, s.free_blocks) == (5, 0, 11)
        # 若按快照释放 7 块，free 会是 13 —— 账面超过真实容量，本测试即防此 bug
        with pytest.raises(ReservationClosed):
            node.write(info.res_id, 3, data_for("p3", BLOCK))

        # 重启后账面仍不超真实容量，已持久化数据可查
        node = make_node(path, clock=clock)
        node.verify_against_disk()
        r = node.reservation(info.res_id)
        assert r.state == "expired" and r.committed_blocks == 5
        assert node.stats().free_blocks == 11

    def test_reclaim_frees_space_for_other_tenant(self, make_node, tmp_path):
        clock = FakeClock()
        node = make_node(clock=clock)
        info = node.reserve("A", "r", 12 * BLOCK, ttl=5)
        node.write(info.res_id, 1, data_for("p", 4 * BLOCK))
        clock.advance(10)
        node.reclaim_expired()
        # A 过期后未写部分释放，B 可以使用（A 已落盘的 4 块仍占着）
        node.reserve("B", "b", 12 * BLOCK)
        with pytest.raises(NoSpace):
            node.reserve("B", "b2", BLOCK)

    def test_reclaim_skips_closed_reservations(self, make_node, tmp_path):
        clock = FakeClock()
        hooks = {}
        node = make_node(clock=clock, hooks=hooks)
        info = node.reserve("A", "r", 10 * BLOCK, ttl=5)
        node.write(info.res_id, 1, data_for("p", 2 * BLOCK))
        clock.advance(10)

        def concurrent_cancel(snapshot, **_kw):
            node.cancel(info.res_id)  # 快照后、应用前，客户端自己取消了

        hooks["reclaim_after_snapshot"] = concurrent_cancel
        reports = node.reclaim_expired()
        assert reports == []  # fencing：已关闭的跳过，不重复释放
        assert node.stats().free_blocks == 14  # 取消释放了 8，提交 2 保留


class TestRestartBookNeverExceedsCapacity:
    @pytest.mark.parametrize("seed", [20261128, 7, 999983])
    def test_randomized_fault_injection(self, make_node, tmp_path, seed):
        """随机操作 + 随机崩溃注入：每步核对账面，每次重启核对账盘一致。"""
        path = tmp_path / "node"
        rng = random.Random(seed)
        clock = FakeClock()
        hooks = {}
        capacity_blocks = 24
        quotas = {"A": 16 * BLOCK, "B": 16 * BLOCK}
        node = make_node(path, capacity_blocks=capacity_blocks, quotas=quotas,
                         clock=clock, hooks=hooks)

        def reopen():
            nonlocal node
            node = make_node(path, capacity_blocks=capacity_blocks, quotas=quotas,
                             clock=clock, hooks=hooks)
            node.verify_against_disk()

        def check_books():
            s = node.stats()
            assert 0 <= s.free_blocks <= capacity_blocks
            assert s.committed_blocks + s.reserved_blocks + s.free_blocks == capacity_blocks
            assert s.committed_blocks <= capacity_blocks
            for t, ts in s.tenants.items():
                assert ts.used_blocks * BLOCK <= ts.quota_bytes

        expected_errors = (
            NoSpace, QuotaExceeded, ReservationClosed, ReservationExhausted,
            WriteConflict, RequestConflict, InvalidState,
        )

        for step in range(400):
            action = rng.choice(
                ["reserve"] * 3 + ["write"] * 4 + ["seal"] + ["cancel"]
                + ["delete"] + ["reclaim"] + ["tick"] + ["crash"] * 2
            )
            open_res = [r for r in node.list_reservations() if r.state == "open"]
            closed_with_blocks = [
                r for r in node.list_reservations()
                if r.state != "open" and r.committed_blocks > 0
            ]
            try:
                if action == "reserve":
                    tenant = rng.choice(["A", "B"])
                    ttl = rng.choice([None, None, 10.0])
                    node.reserve(tenant, f"req-{step}", rng.randint(1, 6) * BLOCK, ttl=ttl)
                elif action == "write" and open_res:
                    r = rng.choice(open_res)
                    seq = rng.randint(0, 4)
                    payload = data_for(f"{r.res_id}:{seq}", rng.randint(1, 3) * BLOCK)
                    if rng.random() < 0.25:  # 25% 概率在块落盘后、账本提交前崩溃
                        hooks["after_blocks_before_ledger"] = (
                            lambda **_: (_ for _ in ()).throw(SimulatedCrash)
                        )
                        crashed = False
                        try:
                            node.write(r.res_id, seq, payload)
                        except SimulatedCrash:
                            crashed = True
                        finally:
                            hooks.pop("after_blocks_before_ledger", None)
                        if crashed:
                            reopen()
                    else:
                        node.write(r.res_id, seq, payload)
                elif action == "seal" and open_res:
                    node.seal(rng.choice(open_res).res_id)
                elif action == "cancel" and open_res:
                    node.cancel(rng.choice(open_res).res_id)
                elif action == "delete" and closed_with_blocks:
                    node.delete_file(rng.choice(closed_with_blocks).res_id)
                elif action == "reclaim":
                    node.reclaim_expired()
                elif action == "tick":
                    clock.advance(rng.randint(1, 30))
                elif action == "crash":
                    reopen()
            except expected_errors:
                pass
            check_books()

        node.verify_against_disk()
        # 终态再重启一次：账面依旧不超真实容量
        reopen()
        check_books()
