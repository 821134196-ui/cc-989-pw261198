"""StorageNode：共享存储的写入预留子系统。

空间按块记账，三个互斥池构成全部容量：

    committed（已落盘）+ held（已预留未写）+ free（可分配）== capacity_blocks

- reserve：按 (tenant, request_id) 幂等；预留即把块从 free 划拨进 held，
  大文件未写满前，这些块物理上不在空闲池，其他客户端借不走。
- write：块先 fsync 落盘，再追加账本；块从 held 转入 committed；
  按 seq 去重，同一请求重试不重复分配。
- seal / cancel：held 归还 free（只释放未写部分）；已落盘数据保留。
- reclaim_expired：快照决策、应用时重算释放量——回收器晚到也不会过释放。
- 崩溃恢复：账本重放 + 盘面扫描对账；已持久化的孤儿块收养进账，
  残缺/无主块回收；重启后账面绝不超过真实容量。
"""

from __future__ import annotations

import hashlib
import heapq
import os
import threading
import time
import uuid
from dataclasses import dataclass

from .blockstore import BlockStore
from .errors import (
    InvalidState,
    NoSpace,
    QuotaExceeded,
    RequestConflict,
    ReservationClosed,
    ReservationExhausted,
    UnknownReservation,
    WriteConflict,
)
from .ledger import Ledger

OPEN, SEALED, CANCELLED, EXPIRED = "open", "sealed", "cancelled", "expired"


@dataclass
class ReservationInfo:
    res_id: str
    tenant: str
    request_id: str
    state: str
    size_bytes: int        # 预留总量（块对齐）
    committed_bytes: int   # 已持久化的数据字节
    committed_blocks: int
    unwritten_bytes: int   # 预留中尚未写入、且他人不可借的部分
    expires_at: float | None


@dataclass
class WriteResult:
    blocks: list[int]
    nbytes: int
    deduped: bool  # True = 同一请求重试，命中已提交数据，未重新分配


@dataclass
class ReclaimReport:
    res_id: str
    snapshot_unwritten_blocks: int  # 回收器决策时看到的未写量（可能已过期）
    released_blocks: int            # 实际释放量（应用时重算）
    kept_blocks: int                # 已持久化、被保留的块数


@dataclass
class TenantStats:
    quota_bytes: int
    used_blocks: int
    data_bytes: int
    remaining_quota_bytes: int


@dataclass
class Stats:
    capacity_bytes: int
    committed_blocks: int
    reserved_blocks: int   # open 预留的未写部分（held，他人不可借）
    free_blocks: int
    data_bytes: int
    tenants: dict[str, TenantStats]


class _Reservation:
    __slots__ = (
        "res_id", "tenant", "request_id", "size_blocks", "state",
        "ttl", "expires_at", "committed_bytes", "blocks", "held", "writes",
    )

    def __init__(self, res_id, tenant, request_id, size_blocks, ttl, expires_at):
        self.res_id = res_id
        self.tenant = tenant
        self.request_id = request_id
        self.size_blocks = size_blocks
        self.state = OPEN
        self.ttl = ttl
        self.expires_at = expires_at
        self.committed_bytes = 0
        self.blocks: list[int] = []        # 已提交块 id（有序）
        self.held: list[int] = []          # 已预留未写块 id（堆）
        self.writes: dict[int, dict] = {}  # seq -> {sha, blocks, nbytes}

    def unwritten_blocks(self) -> int:
        return len(self.held) if self.state == OPEN else 0


class StorageNode:
    def __init__(
        self,
        root: str,
        capacity_bytes: int,
        *,
        block_size: int = 4096,
        quotas: dict[str, int] | None = None,
        clock=None,
        hooks: dict | None = None,
    ):
        capacity_blocks, rem = divmod(capacity_bytes, block_size)
        if rem or capacity_blocks <= 0:
            raise ValueError("capacity_bytes 必须是 block_size 的正整数倍")
        self.root = root
        self.block_size = block_size
        self.capacity_bytes = capacity_blocks * block_size
        self._capacity_blocks = capacity_blocks
        self._quotas = dict(quotas or {})
        self._clock = clock or time.time
        self._hooks = hooks if hooks is not None else {}
        self._lock = threading.RLock()

        os.makedirs(root, exist_ok=True)
        self.blocks = BlockStore(os.path.join(root, "blocks"), block_size)
        records, self._ledger = Ledger.recover(os.path.join(root, "ledger.jsonl"))

        self._reservations: dict[str, _Reservation] = {}
        self._request_index: dict[tuple[str, str], str] = {}
        self._free: list[int] = []  # 空闲块 id 堆
        self._replay(records)
        self._reconcile_with_disk()
        self._check_invariants()

    # ---------------------------------------------------------------- 恢复

    def _replay(self, records: list[dict]) -> None:
        self._free = list(range(self._capacity_blocks))
        heapq.heapify(self._free)
        for rec in records:
            op = rec["op"]
            if op == "reserve":
                r = _Reservation(
                    res_id=rec["res"], tenant=rec["tenant"], request_id=rec["req"],
                    size_blocks=rec["size_blocks"], ttl=rec.get("ttl"),
                    expires_at=rec.get("exp"),
                )
                r.held = list(rec["blocks"])
                heapq.heapify(r.held)
                for bid in r.held:
                    self._free.remove(bid)
                heapq.heapify(self._free)
                self._reservations[r.res_id] = r
                self._request_index[(r.tenant, r.request_id)] = r.res_id
            elif op in ("commit", "adopt"):
                r = self._reservations[rec["res"]]
                r.writes[rec["seq"]] = {
                    "sha": rec["sha"], "blocks": list(rec["blocks"]), "nbytes": rec["bytes"],
                }
                r.blocks.extend(rec["blocks"])
                r.committed_bytes += rec["bytes"]
                for bid in rec["blocks"]:
                    r.held.remove(bid)
                heapq.heapify(r.held)
                if rec.get("exp") is not None:
                    r.expires_at = rec["exp"]
            elif op == "close":
                r = self._reservations[rec["res"]]
                r.state = rec["state"]
                for bid in r.held:
                    heapq.heappush(self._free, bid)
                r.held = []
            elif op == "free_blocks":
                r = self._reservations[rec["res"]]
                ids = set(rec["blocks"])
                r.blocks = [b for b in r.blocks if b not in ids]
                r.committed_bytes -= rec["bytes"]
                for bid in ids:
                    heapq.heappush(self._free, bid)
            else:
                raise ValueError(f"未知账本记录: {op}")

    def _reconcile_with_disk(self) -> None:
        """盘面是已提交数据的最终事实。孤儿块：完整且归属 open 预留 -> 收养进账；
        其余（无主 / 残缺 / 重复）-> 回收，不进账。损坏块直接回收。"""
        valid, corrupt = self.blocks.scan()
        for bid in corrupt:
            self.blocks.delete(bid)
        committed = {b for r in self._reservations.values() for b in r.blocks}
        orphans: dict[tuple[str, int], list[tuple[int, dict]]] = {}
        for bid, hdr in valid.items():
            if bid not in committed:
                orphans.setdefault((hdr["res"], hdr["seq"]), []).append((bid, hdr))
        for (res_id, seq), members in sorted(orphans.items()):
            r = self._reservations.get(res_id)
            cnt = members[0][1]["cnt"]
            sha = members[0][1]["sha"]
            ids = [m[0] for m in members]
            complete = (
                len(members) == cnt
                and sorted(m[1]["idx"] for m in members) == list(range(cnt))
                and all(m[1]["sha"] == sha for m in members)
            )
            if (
                r is not None
                and r.state == OPEN
                and complete
                and seq not in r.writes
                and all(bid in r.held for bid in ids)  # 块确属该预留划拨
            ):
                # 崩溃前已持久化、账本未及记录：收养进预留，账面补齐
                members.sort(key=lambda m: m[1]["idx"])
                ids = [m[0] for m in members]
                nbytes = sum(m[1]["len"] for m in members)
                self._ledger.append(
                    op="adopt", res=res_id, seq=seq, sha=sha,
                    blocks=ids, bytes=nbytes, exp=r.expires_at,
                )
                r.writes[seq] = {"sha": sha, "blocks": ids, "nbytes": nbytes}
                r.blocks.extend(ids)
                r.committed_bytes += nbytes
                for bid in ids:
                    r.held.remove(bid)
                heapq.heapify(r.held)
            else:
                for bid, _ in members:
                    self.blocks.delete(bid)

    # ------------------------------------------------------------ 不变量

    def _committed_blocks(self) -> int:
        return sum(len(r.blocks) for r in self._reservations.values())

    def _reserved_blocks(self) -> int:
        return sum(r.unwritten_blocks() for r in self._reservations.values())

    def _tenant_used_blocks(self, tenant: str) -> int:
        return sum(
            len(r.blocks) + len(r.held)
            for r in self._reservations.values()
            if r.tenant == tenant
        )

    def _quota_blocks(self, tenant: str) -> int:
        return self._quotas.get(tenant, self.capacity_bytes) // self.block_size

    def _check_invariants(self) -> None:
        committed = self._committed_blocks()
        reserved = self._reserved_blocks()
        assert committed + reserved + len(self._free) == self._capacity_blocks, (
            f"账面不平: committed={committed} reserved={reserved} "
            f"free={len(self._free)} capacity={self._capacity_blocks}"
        )
        assert committed <= self._capacity_blocks, "账面超过真实容量"
        committed_set = {b for r in self._reservations.values() for b in r.blocks}
        held_set = {b for r in self._reservations.values() for b in r.held}
        free_set = set(self._free)
        assert len(committed_set) == committed, "块被重复记账"
        assert not (committed_set & held_set), "块同时处于已提交与已预留"
        assert not (committed_set & free_set), "块同时处于已提交与空闲"
        assert not (held_set & free_set), "块同时处于已预留与空闲"
        assert all(0 <= b < self._capacity_blocks for b in committed_set | held_set)
        for tenant in {r.tenant for r in self._reservations.values()}:
            assert self._tenant_used_blocks(tenant) <= self._quota_blocks(tenant), (
                f"租户 {tenant} 额度透支"
            )

    def verify_against_disk(self) -> bool:
        """账面与真实盘面对账：重启后账面不得超过真实容量。测试用。"""
        with self._lock:
            self._check_invariants()
            valid, corrupt = self.blocks.scan()
            assert not corrupt, f"盘上存在损坏块: {corrupt}"
            committed = {b for r in self._reservations.values() for b in r.blocks}
            assert set(valid) == committed, (
                f"账盘不符: 仅在盘上={sorted(set(valid) - committed)}, "
                f"仅在账上={sorted(committed - set(valid))}"
            )
            return True

    # ------------------------------------------------------------ 客户端 API

    def reserve(self, tenant: str, request_id: str, size_bytes: int, *, ttl: float | None = None) -> ReservationInfo:
        if not tenant:
            raise ValueError("tenant 不能为空")
        if size_bytes <= 0:
            raise ValueError("size_bytes 必须为正")
        size_blocks = -(-size_bytes // self.block_size)  # 向上取整到块
        with self._lock:
            key = (tenant, request_id)
            if key in self._request_index:
                r = self._reservations[self._request_index[key]]
                if r.size_blocks != size_blocks:
                    raise RequestConflict(
                        f"request_id {request_id!r} 已以 {r.size_blocks} 块预留，"
                        f"重试却请求 {size_blocks} 块"
                    )
                return self._info(r)  # 同一请求重试：返回原预留，不重复占用
            if self._tenant_used_blocks(tenant) + size_blocks > self._quota_blocks(tenant):
                raise QuotaExceeded(f"租户 {tenant} 额度不足")
            if len(self._free) < size_blocks:
                raise NoSpace("容量不足：空闲块池不足以满足新预留（他人预留不可借）")
            r = _Reservation(
                res_id=uuid.uuid4().hex[:16], tenant=tenant, request_id=request_id,
                size_blocks=size_blocks, ttl=ttl,
                expires_at=(self._clock() + ttl) if ttl else None,
            )
            r.held = [heapq.heappop(self._free) for _ in range(size_blocks)]
            heapq.heapify(r.held)
            self._ledger.append(
                op="reserve", res=r.res_id, tenant=tenant, req=request_id,
                size_blocks=size_blocks, ttl=ttl, exp=r.expires_at, blocks=r.held,
            )
            self._reservations[r.res_id] = r
            self._request_index[key] = r.res_id
            return self._info(r)

    def write(self, res_id: str, seq: int, data: bytes) -> WriteResult:
        if not data:
            raise ValueError("不允许空写入")
        with self._lock:
            r = self._get(res_id)
            if r.state != OPEN:
                raise ReservationClosed(f"预留 {res_id} 已 {r.state}")
            sha = hashlib.sha256(data).hexdigest()
            prior = r.writes.get(seq)
            if prior is not None:
                if prior["sha"] != sha:
                    raise WriteConflict(f"seq {seq} 已提交过不同数据")
                return WriteResult(list(prior["blocks"]), prior["nbytes"], deduped=True)
            cnt = -(-len(data) // self.block_size)
            if cnt > len(r.held):
                raise ReservationExhausted(
                    f"本次写入需 {cnt} 块，预留仅剩 {len(r.held)} 块未写"
                )
            ids = [heapq.heappop(r.held) for _ in range(cnt)]
            for i, bid in enumerate(ids):
                chunk = data[i * self.block_size : (i + 1) * self.block_size]
                self.blocks.write(bid, {
                    "res": res_id, "tenant": r.tenant, "seq": seq,
                    "sha": sha, "idx": i, "cnt": cnt, "len": len(chunk),
                }, chunk)
            # 故障注入点：块已 fsync 落盘、账本尚未提交——模拟此处崩溃
            self._fire("after_blocks_before_ledger", res_id=res_id, seq=seq)
            if r.ttl:
                r.expires_at = self._clock() + r.ttl  # 滑动租约
            self._ledger.append(
                op="commit", res=res_id, seq=seq, sha=sha,
                blocks=ids, bytes=len(data), exp=r.expires_at,
            )
            r.writes[seq] = {"sha": sha, "blocks": ids, "nbytes": len(data)}
            r.blocks.extend(ids)
            r.committed_bytes += len(data)
            return WriteResult(ids, len(data), deduped=False)

    def seal(self, res_id: str) -> ReservationInfo:
        """写满（或接受当前已写部分）后封存：释放未写部分。"""
        return self._close(res_id, SEALED)

    def cancel(self, res_id: str) -> ReservationInfo:
        """取消：释放未写部分；已落盘数据保留为部分文件（可 delete_file 清除）。"""
        return self._close(res_id, CANCELLED)

    def _close(self, res_id: str, target: str) -> ReservationInfo:
        with self._lock:
            r = self._get(res_id)
            if r.state == target:
                return self._info(r)  # 幂等：重复关闭不重复释放
            if r.state != OPEN:
                raise ReservationClosed(f"预留 {res_id} 已 {r.state}，不能再转为 {target}")
            released = len(r.held)
            for bid in r.held:
                heapq.heappush(self._free, bid)
            r.held = []
            r.state = target
            self._ledger.append(op="close", res=res_id, state=target, released_blocks=released)
            return self._info(r)

    def delete_file(self, res_id: str) -> int:
        """删除已关闭预留对应的（部分）文件，释放其已提交块。返回释放块数。"""
        with self._lock:
            r = self._get(res_id)
            if r.state == OPEN:
                raise InvalidState("预留仍 open，先 seal/cancel 再删除")
            if not r.blocks:
                return 0
            ids, nbytes = list(r.blocks), r.committed_bytes
            self._ledger.append(op="free_blocks", res=res_id, blocks=ids, bytes=nbytes)
            for bid in ids:
                self.blocks.delete(bid)
                heapq.heappush(self._free, bid)
            r.blocks.clear()
            r.committed_bytes = 0
            return len(ids)

    # ------------------------------------------------------------ 回收器

    def reclaim_expired(self) -> list[ReclaimReport]:
        """回收过期预留。两阶段：快照决策 -> 应用时重算。

        回收器晚到（快照后客户端又写入并持久化）也不会过释放：
        释放量以应用时账面为准，已落盘数据保留为部分文件。
        """
        now = self._clock()
        with self._lock:
            snapshot = [
                (r.res_id, r.unwritten_blocks())
                for r in self._reservations.values()
                if r.state == OPEN and r.expires_at is not None and r.expires_at <= now
            ]
        # 故障注入点：回收器拍完快照、尚未应用——模拟"晚到"窗口
        self._fire("reclaim_after_snapshot", snapshot=snapshot)
        reports = []
        with self._lock:
            for res_id, snap_unwritten in snapshot:
                r = self._reservations.get(res_id)
                if r is None or r.state != OPEN:
                    continue  # 期间已被关闭： fencing，跳过
                released = len(r.held)  # 关键：不信过期快照，按当前账面释放
                for bid in r.held:
                    heapq.heappush(self._free, bid)
                r.held = []
                r.state = EXPIRED
                self._ledger.append(op="close", res=res_id, state=EXPIRED, released_blocks=released)
                reports.append(ReclaimReport(res_id, snap_unwritten, released, len(r.blocks)))
        return reports

    # ------------------------------------------------------------ 查询

    def reservation(self, res_id: str) -> ReservationInfo:
        with self._lock:
            return self._info(self._get(res_id))

    def list_reservations(self) -> list[ReservationInfo]:
        with self._lock:
            return [self._info(r) for r in self._reservations.values()]

    def stats(self) -> Stats:
        with self._lock:
            per_tenant: dict[str, list[int]] = {}
            for r in self._reservations.values():
                t = per_tenant.setdefault(r.tenant, [0, 0])
                t[0] += len(r.blocks) + len(r.held)
                t[1] += r.committed_bytes
            tenants = {
                name: TenantStats(
                    quota_bytes=self._quota_blocks(name) * self.block_size,
                    used_blocks=used,
                    data_bytes=data,
                    remaining_quota_bytes=(self._quota_blocks(name) - used) * self.block_size,
                )
                for name, (used, data) in per_tenant.items()
            }
            return Stats(
                capacity_bytes=self.capacity_bytes,
                committed_blocks=self._committed_blocks(),
                reserved_blocks=self._reserved_blocks(),
                free_blocks=len(self._free),
                data_bytes=sum(r.committed_bytes for r in self._reservations.values()),
                tenants=tenants,
            )

    # ------------------------------------------------------------ 内部

    def _get(self, res_id: str) -> _Reservation:
        try:
            return self._reservations[res_id]
        except KeyError:
            raise UnknownReservation(res_id) from None

    def _info(self, r: _Reservation) -> ReservationInfo:
        return ReservationInfo(
            res_id=r.res_id, tenant=r.tenant, request_id=r.request_id, state=r.state,
            size_bytes=r.size_blocks * self.block_size,
            committed_bytes=r.committed_bytes,
            committed_blocks=len(r.blocks),
            unwritten_bytes=r.unwritten_blocks() * self.block_size,
            expires_at=r.expires_at,
        )

    def _fire(self, point: str, **kw) -> None:
        hook = self._hooks.get(point)
        if hook is not None:
            hook(**kw)

    def close(self) -> None:
        self._ledger.close()
