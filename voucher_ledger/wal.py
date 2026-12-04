"""Append-only write-ahead log with per-record CRC.

Each line is ``<crc32-hex>\\t<json>``.  A torn or corrupted tail is ignored
during replay, which is what a crash between ``write`` and ``fsync`` looks
like.  All state changes that must survive a crash are appended here *before*
the corresponding change is applied to the SQLite tables.
"""
from __future__ import annotations

import json
import os
import time
import zlib
from typing import Iterator


class WalError(Exception):
    """Raised when a log is malformed at a point that must have been intact."""


def _canonical(body: dict) -> str:
    return json.dumps(body, sort_keys=True, separators=(",", ":"))


class Wal:
    def __init__(self, path: str, fsync: bool = True) -> None:
        self.path = path
        self.fsync = fsync
        self._seq = 0
        self._fd = os.open(path, os.O_APPEND | os.O_CREAT | os.O_WRONLY, 0o644)
        for rec, _off in self._read():
            self._seq = max(self._seq, int(rec["seq"]))

    # -- writing --------------------------------------------------------
    def append(self, rtype: str, **data) -> dict:
        self._seq += 1
        body = {
            "seq": self._seq,
            "ts": round(time.time(), 6),
            "type": rtype,
            "data": data,
        }
        encoded = _canonical(body)
        crc = zlib.crc32(encoded.encode("utf-8")) & 0xFFFFFFFF
        line = f"{crc:08x}\t{encoded}\n".encode("utf-8")
        os.write(self._fd, line)
        if self.fsync:
            os.fsync(self._fd)
        return body

    def sync(self) -> None:
        if self.fsync:
            os.fsync(self._fd)

    def close(self) -> None:
        try:
            os.close(self._fd)
        except OSError:
            pass

    # -- reading --------------------------------------------------------
    def _read(self) -> Iterator[tuple[dict, int]]:
        """Yield (record, byte_offset_end) until the first damaged line."""
        try:
            f = open(self.path, "rb")
        except FileNotFoundError:
            return
        with f:
            offset = 0
            for raw in f:
                if not raw.endswith(b"\n"):
                    return  # torn final write
                try:
                    crc_hex, encoded = raw[:-1].split(b"\t", 1)
                    crc = int(crc_hex.decode("ascii"), 16)
                    text = encoded.decode("utf-8")
                    body = json.loads(text)
                    if (zlib.crc32(text.encode("utf-8")) & 0xFFFFFFFF) != crc:
                        return
                    if _canonical(body) != text:
                        return
                except (ValueError, UnicodeDecodeError, json.JSONDecodeError):
                    return
                offset += len(raw)
                yield body, offset

    def records(self) -> list[dict]:
        return [rec for rec, _off in self._read()]

    def records_since(self, seq: int) -> list[dict]:
        return [rec for rec in self.records() if int(rec["seq"]) > seq]

    def valid_prefix_end(self) -> int:
        end = 0
        for _rec, off in self._read():
            end = off
        return end

    def truncate_damaged_tail(self) -> int:
        """Drop the unparseable suffix; return the number of bytes dropped."""
        valid = self.valid_prefix_end()
        size = os.path.getsize(self.path)
        if valid < size:
            os.truncate(self.path, valid)
            os.fsync(self._fd)
        return size - valid
