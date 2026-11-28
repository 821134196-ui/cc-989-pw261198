"""追加式账本（JSON Lines），每条记录落盘即 fsync。

账本是"账面"的唯一来源：reserve / commit / adopt / close / free_blocks。
恢复时顺序重放；文件尾部可能被崩溃撕裂（torn tail），
恢复时截断到最后一条完整记录，绝不让半条记录进入账面。
"""

from __future__ import annotations

import json
import os


class Ledger:
    def __init__(self, path: str):
        self.path = path
        self._f = open(path, "ab")

    @classmethod
    def recover(cls, path: str) -> tuple[list[dict], "Ledger"]:
        """读取全部完整记录，截断撕裂尾部，返回 (records, 可追加的 Ledger)。"""
        records: list[dict] = []
        good_end = 0
        if os.path.exists(path):
            with open(path, "rb") as f:
                while True:
                    pos = f.tell()
                    line = f.readline()
                    if not line:  # EOF：全部消费完毕
                        good_end = pos
                        break
                    if not line.endswith(b"\n"):  # 撕裂行：没有换行符
                        break
                    try:
                        records.append(json.loads(line))
                    except json.JSONDecodeError:  # 撕裂行：JSON 不完整
                        break
                    good_end = f.tell()
            if os.path.getsize(path) > good_end:
                with open(path, "r+b") as f:
                    f.truncate(good_end)
        return records, cls(path)

    def append(self, **record) -> None:
        data = (json.dumps(record, sort_keys=True) + "\n").encode("utf-8")
        self._f.write(data)
        self._f.flush()
        os.fsync(self._f.fileno())

    def close(self) -> None:
        try:
            self._f.close()
        except Exception:
            pass
