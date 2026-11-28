"""预留语义：幂等重试、不可借用、取消释放未写部分、额度、双租户写满磁盘。"""

import threading

import pytest

from storage_reservation import (
    NoSpace,
    QuotaExceeded,
    RequestConflict,
    ReservationClosed,
    ReservationExhausted,
    WriteConflict,
)
from conftest import BLOCK, data_for


class TestIdempotentReserve:
    def test_retry_same_request_returns_same_reservation(self, make_node, tmp_path):
        path = tmp_path / "node"
        node = make_node(path)
        first = node.reserve("A", "req-1", 4 * BLOCK)
        # 客户端在收到响应前"崩溃"：重开节点后重试同一请求
        node = make_node(path)
        second = node.reserve("A", "req-1", 4 * BLOCK)
        assert second.res_id == first.res_id
        assert len(node.list_reservations()) == 1
        # 账面只计一次：预留 4 块，空闲 12 块
        s = node.stats()
        assert s.reserved_blocks == 4 and s.free_blocks == 12

    def test_retry_with_different_size_rejected(self, make_node):
        node = make_node()
        node.reserve("A", "req-1", 4 * BLOCK)
        with pytest.raises(RequestConflict):
            node.reserve("A", "req-1", 8 * BLOCK)

    def test_different_tenants_same_request_id_are_distinct(self, make_node):
        node = make_node()
        a = node.reserve("A", "req-1", 2 * BLOCK)
        b = node.reserve("B", "req-1", 3 * BLOCK)
        assert a.res_id != b.res_id


class TestReservationExclusivity:
    def test_reserved_space_cannot_be_borrowed(self, make_node):
        """大文件未写满时，其他客户端不能借走预留空间。"""
        node = make_node(capacity_blocks=16)
        node.reserve("A", "big-upload", 12 * BLOCK)  # 一个字节都还没写
        # B 只能拿到剩余 4 块；要 5 块必须失败——即使 A 的 12 块还空着
        with pytest.raises(NoSpace):
            node.reserve("B", "b-1", 5 * BLOCK)
        node.reserve("B", "b-2", 4 * BLOCK)
        assert node.stats().free_blocks == 0

    def test_reservation_guarantees_its_writes(self, make_node):
        """预留成功后，写满整个预留不应再遇到容量失败。"""
        node = make_node(capacity_blocks=8)
        info = node.reserve("A", "r", 8 * BLOCK)
        for seq in range(8):
            node.write(info.res_id, seq, data_for(f"w{seq}", BLOCK))
        assert node.stats().free_blocks == 0
        node.verify_against_disk()

    def test_write_beyond_reservation_rejected(self, make_node):
        node = make_node(capacity_blocks=8)
        info = node.reserve("A", "r", 2 * BLOCK)
        node.write(info.res_id, 1, data_for("a", 2 * BLOCK))
        with pytest.raises(ReservationExhausted):
            node.write(info.res_id, 2, data_for("b", BLOCK))


class TestIdempotentWrite:
    def test_retry_same_seq_deduped(self, make_node):
        node = make_node()
        info = node.reserve("A", "r", 4 * BLOCK)
        payload = data_for("chunk-7", 2 * BLOCK)
        first = node.write(info.res_id, 7, payload)
        again = node.write(info.res_id, 7, payload)  # 同一请求重试
        assert again.deduped and again.blocks == first.blocks
        assert node.stats().committed_blocks == 2  # 没有重复分配

    def test_same_seq_different_data_conflicts(self, make_node):
        node = make_node()
        info = node.reserve("A", "r", 4 * BLOCK)
        node.write(info.res_id, 7, data_for("x", BLOCK))
        with pytest.raises(WriteConflict):
            node.write(info.res_id, 7, data_for("y", BLOCK))


class TestCancelAndSeal:
    def test_cancel_releases_only_unwritten(self, make_node):
        """取消释放未使用部分；已落盘的 6 块保留为部分文件。"""
        node = make_node(capacity_blocks=16)
        info = node.reserve("A", "r", 10 * BLOCK)
        for seq in range(6):
            node.write(info.res_id, seq, data_for(f"c{seq}", BLOCK))
        done = node.cancel(info.res_id)
        assert done.state == "cancelled"
        s = node.stats()
        assert s.reserved_blocks == 0       # 未写 4 块已释放
        assert s.committed_blocks == 6      # 已落盘 6 块保留
        assert s.free_blocks == 10
        freed = node.delete_file(info.res_id)  # 部分文件显式清除
        assert freed == 6
        assert node.stats().free_blocks == 16
        node.verify_against_disk()

    def test_seal_releases_unwritten(self, make_node):
        node = make_node(capacity_blocks=16)
        info = node.reserve("A", "r", 10 * BLOCK)
        node.write(info.res_id, 1, data_for("d", 6 * BLOCK))
        node.seal(info.res_id)
        s = node.stats()
        assert (s.committed_blocks, s.reserved_blocks, s.free_blocks) == (6, 0, 10)

    def test_double_cancel_does_not_double_release(self, make_node):
        node = make_node(capacity_blocks=16)
        info = node.reserve("A", "r", 10 * BLOCK)
        node.cancel(info.res_id)
        node.cancel(info.res_id)  # 幂等，不重复释放
        assert node.stats().free_blocks == 16
        with pytest.raises(ReservationClosed):
            node.write(info.res_id, 1, data_for("z", BLOCK))

    def test_seal_then_cancel_rejected(self, make_node):
        node = make_node()
        info = node.reserve("A", "r", 2 * BLOCK)
        node.seal(info.res_id)
        with pytest.raises(ReservationClosed):
            node.cancel(info.res_id)


class TestQuota:
    def test_quota_enforced_and_remaining_reported(self, make_node):
        quotas = {"A": 6 * BLOCK, "B": 6 * BLOCK}
        node = make_node(capacity_blocks=16, quotas=quotas)
        node.reserve("A", "r1", 4 * BLOCK)
        with pytest.raises(QuotaExceeded):  # 磁盘有空闲，但 A 的额度不够
            node.reserve("A", "r2", 3 * BLOCK)
        s = node.stats()
        assert s.tenants["A"].remaining_quota_bytes == 2 * BLOCK
        node.reserve("B", "r1", 6 * BLOCK)  # B 不受 A 影响
        assert node.stats().tenants["B"].remaining_quota_bytes == 0

    def test_cancel_restores_quota(self, make_node):
        quotas = {"A": 6 * BLOCK}
        node = make_node(capacity_blocks=16, quotas=quotas)
        info = node.reserve("A", "r1", 6 * BLOCK)
        node.cancel(info.res_id)
        node.reserve("A", "r2", 6 * BLOCK)  # 额度已恢复


class TestTwoTenantsFillDisk:
    def test_concurrent_fill_exact_accounting(self, make_node, tmp_path):
        """两位租户同时把磁盘写满：分配总量恰好等于容量，账盘一致。"""
        path = tmp_path / "node"
        capacity_blocks = 64
        quotas = {"A": 48 * BLOCK, "B": 48 * BLOCK}  # 额度之和 > 容量，容量是硬约束
        node = make_node(path, capacity_blocks=capacity_blocks, quotas=quotas)
        barrier = threading.Barrier(2)
        errors = []

        def worker(tenant):
            seq = 0
            try:
                barrier.wait(timeout=10)
                while True:
                    try:
                        info = node.reserve(tenant, f"{tenant}-{seq}", BLOCK)
                    except (NoSpace, QuotaExceeded):
                        break
                    node.write(info.res_id, 0, data_for(f"{tenant}:{seq}", BLOCK))
                    node.seal(info.res_id)
                    seq += 1
            except Exception as e:  # noqa: BLE001
                errors.append(e)

        threads = [threading.Thread(target=worker, args=(t,)) for t in ("A", "B")]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        assert not errors
        assert all(not t.is_alive() for t in threads)

        s = node.stats()
        # 磁盘被恰好写满：不多不少
        assert s.committed_blocks == capacity_blocks
        assert s.free_blocks == 0
        assert s.tenants["A"].used_blocks + s.tenants["B"].used_blocks == capacity_blocks
        assert s.tenants["A"].used_blocks <= 48
        assert s.tenants["B"].used_blocks <= 48
        # 写满后再预留必须失败
        with pytest.raises((NoSpace, QuotaExceeded)):
            node.reserve("A", "one-more", BLOCK)
        node.verify_against_disk()

        # 重启后账面不变：仍然恰好写满，不超真实容量
        node = make_node(path, capacity_blocks=capacity_blocks, quotas=quotas)
        node.verify_against_disk()
        s = node.stats()
        assert s.committed_blocks == capacity_blocks and s.free_blocks == 0
