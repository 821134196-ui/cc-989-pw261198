import hashlib

import pytest

from storage_reservation import StorageNode

BLOCK = 4096


class SimulatedCrash(Exception):
    """故障注入：模拟进程在故障点崩溃。"""


class FakeClock:
    def __init__(self, t: float = 1_000.0):
        self.t = t

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


def data_for(tag: str, nbytes: int) -> bytes:
    """由 tag 确定性生成 nbytes 数据（重试时内容一致，便于去重验证）。"""
    unit = hashlib.sha256(tag.encode()).digest()
    return (unit * (nbytes // len(unit) + 1))[:nbytes]


@pytest.fixture
def block():
    return BLOCK


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def make_node(tmp_path):
    """创建/重开节点。同一 path 再次调用即模拟重启恢复。"""
    def _make(path=None, capacity_blocks=16, quotas=None, clock=None, hooks=None):
        path = path or (tmp_path / "node")
        return StorageNode(
            str(path), capacity_blocks * BLOCK,
            block_size=BLOCK, quotas=quotas, clock=clock, hooks=hooks,
        )
    return _make
