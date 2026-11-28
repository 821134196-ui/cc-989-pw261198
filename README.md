# storage-reservation：共享存储的写入预留

为共享存储实现文件写入预留：客户端先预留空间再写大文件，未写满前预留空间
别人借不走；取消只释放未写部分；进程崩溃后已持久化的数据不丢、不重算；
重启恢复后**账面空间绝不超过真实容量**。

## 运行测试

```bash
python3 -m venv .venv && .venv/bin/pip install pytest
.venv/bin/pytest
```

## 空间模型

空间按块（默认 4 KiB）记账，三个互斥的池构成全部容量：

```
committed（已落盘）+ held（已预留未写）+ free（可分配）== capacity
```

- **reserve(tenant, request_id, size)**：预留即把块从 `free` 划拨进该预留的
  `held` 池——大文件一个字节还没写，这些块物理上就不在空闲池里，
  其他客户端借不走。按 `(tenant, request_id)` 幂等：同一请求重试返回原预留，
  不重复占用；同 key 不同参数报 `RequestConflict`。
- **write(res_id, seq, data)**：块从 `held` 转入 `committed`。落盘顺序：
  块文件 fsync → 账本追加 fsync。按 `seq` 去重：同一请求重试命中已提交数据
  （`deduped=True`），不重复分配；同 `seq` 不同数据报 `WriteConflict`。
- **seal / cancel**：`held` 归还 `free`（只释放未写部分）。已落盘数据保留——
  取消后成为租户名下的部分文件，`delete_file` 才清除。重复关闭幂等，
  不会重复释放。
- **reclaim_expired**：回收过期租约。两阶段：快照决策 → 应用时**重算**释放量。
  回收器晚到（快照后客户端又写入并持久化）也不会按过期快照多释放；
  期间已关闭的预留被 fencing 跳过。
- **额度**：每租户 quota（字节），`committed + held` 不得透支；磁盘有空闲但
  额度不足报 `QuotaExceeded`，额度充足但容量不足报 `NoSpace`。

## 持久化与崩溃恢复

- **账本**（`ledger.jsonl`）：追加式 JSONL，每条 fsync。恢复时截断撕裂尾部，
  半条记录不进账。
- **块**（`blocks/`）：一块一文件，512 B 头区（归属元数据 + CRC）+ 数据区，
  `tmp + rename + fsync(目录)` 原子落盘。头区记录 `(res, tenant, seq, sha,
  idx, cnt)`，使盘面扫描能把孤儿块归属到具体预留的具体一次写入。
- **恢复对账**：重放账本 → 扫描盘面 →
  - 盘上有效块、账上无记录、且完整属于某个 open 预留 → **收养进账**
    （崩溃前已持久化的数据不丢，账面补齐）；
  - 残缺组 / 无主块 / 损坏块 → 回收，不进账；
  - 之后断言三池不变量，且账上 committed 集合 == 盘上有效块集合。

因此重启后：账面 committed 不超过真实容量，free 不多报（不少报），
已持久化数据可被查账并去重命中。

## 故障模拟（测试即模拟）

| 场景 | 测试 | 核对点 |
| --- | --- | --- |
| 同一请求重试 | `test_retry_same_request_returns_same_reservation`、`test_retry_same_seq_deduped`、`test_persisted_blocks_adopted_on_restart` | 重试不重复预留/分配；崩溃后重试命中已收养块 |
| 预留不可借 | `test_reserved_space_cannot_be_borrowed`、`test_reservation_guarantees_its_writes` | 未写满的预留他人借不走；预留后写满不再遇容量失败 |
| 取消释放未写部分 | `test_cancel_releases_only_unwritten`、`test_double_cancel_does_not_double_release` | 只释放未写部分；已落盘保留；重复取消不重复释放 |
| 回收器晚到 | `test_reclaimer_recomputes_release_at_apply_time`、`test_reclaim_skips_closed_reservations` | 应用时重算释放量（快照 7 块、实放 5 块）；fencing 跳过已关闭 |
| 两租户同时写满磁盘 | `test_concurrent_fill_exact_accounting` | 双线程抢写，committed 恰好等于容量、free=0、额度不透支、重启后账盘一致 |
| 失败可恢复性 | `test_persisted_blocks_adopted_on_restart`、`test_torn_ledger_tail_truncated`、`test_corrupt_block_file_reclaimed`、`test_partial_orphan_group_reclaimed` | 已持久化数据收养；撕裂账本截断；损坏/残缺块回收 |
| 账面不超真实容量 | `test_randomized_fault_injection`（3 种子 × 400 步） | 随机操作+随机崩溃注入，每步核对三池不变量，每次重启账盘对账 |

故障注入通过 `StorageNode(hooks={...})` 的两个埋点：
`after_blocks_before_ledger`（块已落盘、账本未提交——崩溃窗口）和
`reclaim_after_snapshot`（回收器快照后、应用前——晚到窗口）。

## 设计取舍

- 单 `RLock` 串行化所有账面变更：简单、可推理，模拟规模下足够；
  块 fsync 在锁内进行，换取"账本提交前块必已落盘"的硬顺序。
- 取消/回收保留已落盘数据为部分文件（而非立即清除）：与"有些数据其实
  已持久化"的事实一致，清除显式化（`delete_file`），账面始终可核对。
- 回收器"决策以快照、释放以应用时为准"：客户端在晚到窗口内的写入不会
  被吞，也不会让 free 虚高超过真实容量。
