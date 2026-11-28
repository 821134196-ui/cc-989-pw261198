"""错误类型。所有可被客户端捕获的错误都继承 StorageError。"""


class StorageError(Exception):
    """存储层错误的基类。"""


class NoSpace(StorageError):
    """全局容量不足：已提交 + 已预留 + 新请求 > 真实容量。"""


class QuotaExceeded(StorageError):
    """租户额度不足（即使磁盘整体还有空闲）。"""


class UnknownReservation(StorageError):
    """预留 id 不存在。"""


class ReservationClosed(StorageError):
    """预留已关闭（sealed / cancelled / expired），不能再写。"""


class ReservationExhausted(StorageError):
    """本次写入超过该预留剩余未写额度。"""


class WriteConflict(StorageError):
    """同一 seq 的重试写入了不同数据。"""


class RequestConflict(StorageError):
    """同一 request_id 的重试携带了不同参数。"""


class InvalidState(StorageError):
    """当前状态下不允许该操作（如删除仍 open 的文件）。"""
