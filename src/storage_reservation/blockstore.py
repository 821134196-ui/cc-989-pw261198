"""物理块层：一个块一个文件，写时 tmp+rename+fsync，保证单块原子落盘。

块布局：固定 512 字节头区（MAGIC(4B) | header_json_len(4B, BE) | header_json，
零填充）+ block_size 字节数据区（零填充）。元数据开销独立于数据块，
与真实文件系统一致（inode 等元数据不占数据块）。

header 携带归属信息（res/tenant/seq/sha/idx/cnt），恢复时盘面扫描据此
把"已持久化但账本未及记录"的孤儿块收养回对应预留。
"""

from __future__ import annotations

import json
import os
import struct
import zlib

MAGIC = b"RSV1"
HEADER_REGION = 512


class CorruptBlock(Exception):
    pass


def _fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class BlockStore:
    def __init__(self, dir_path: str, block_size: int):
        self.dir = dir_path
        self.block_size = block_size
        os.makedirs(dir_path, exist_ok=True)

    def _path(self, bid: int) -> str:
        return os.path.join(self.dir, f"{bid:08x}.blk")

    def write(self, bid: int, header: dict, payload: bytes) -> None:
        if len(payload) > self.block_size:
            raise ValueError("payload exceeds block size")
        header = dict(header)
        header["crc"] = zlib.crc32(payload) & 0xFFFFFFFF
        hj = json.dumps(header, sort_keys=True).encode("utf-8")
        head = MAGIC + struct.pack(">I", len(hj)) + hj
        if len(head) > HEADER_REGION:
            raise ValueError("header exceeds header region")
        raw = head.ljust(HEADER_REGION, b"\0") + payload.ljust(self.block_size, b"\0")
        tmp = self._path(bid) + ".tmp"
        with open(tmp, "wb") as f:
            f.write(raw)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self._path(bid))
        _fsync_dir(self.dir)

    def read(self, bid: int) -> tuple[dict, bytes]:
        with open(self._path(bid), "rb") as f:
            raw = f.read()
        return self._decode(raw)

    def _decode(self, raw: bytes) -> tuple[dict, bytes]:
        if len(raw) != HEADER_REGION + self.block_size or not raw.startswith(MAGIC):
            raise CorruptBlock("bad length or magic")
        (hlen,) = struct.unpack(">I", raw[4:8])
        if hlen > HEADER_REGION - 8:
            raise CorruptBlock("header length out of range")
        try:
            header = json.loads(raw[8 : 8 + hlen])
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            raise CorruptBlock("bad header") from e
        payload = raw[HEADER_REGION : HEADER_REGION + header.get("len", 0)]
        if len(payload) != header.get("len") or zlib.crc32(payload) & 0xFFFFFFFF != header.get("crc"):
            raise CorruptBlock("payload crc mismatch")
        return header, payload

    def scan(self) -> tuple[dict[int, dict], list[int]]:
        """返回 (有效块 bid->header, 损坏块 bid 列表)。同时清理残留的 .tmp。"""
        valid: dict[int, dict] = {}
        corrupt: list[int] = []
        for name in os.listdir(self.dir):
            full = os.path.join(self.dir, name)
            if name.endswith(".tmp"):  # 崩溃残留的临时文件：清理
                os.unlink(full)
                continue
            if not name.endswith(".blk"):
                continue
            try:
                bid = int(name[:-4], 16)
            except ValueError:
                corrupt.append(-1)
                os.unlink(full)
                continue
            try:
                with open(full, "rb") as f:
                    header, _ = self._decode(f.read())
                valid[bid] = header
            except (CorruptBlock, OSError, KeyError):
                corrupt.append(bid)
        return valid, corrupt

    def delete(self, bid: int) -> None:
        try:
            os.unlink(self._path(bid))
        except FileNotFoundError:
            pass
        _fsync_dir(self.dir)
