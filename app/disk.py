"""The writable restore disk.

The disk file is a fixed-size RAW file created with the same length as the
backup.  It is sparse on filesystems that support sparse files: untouched
blocks read as zeroes but are *not* considered landed until either a write or
a backfill has stored them and SQLite has recorded that fact.
"""

from __future__ import annotations

import os
import threading


class DiskImage:
    def __init__(self, path: str, block_size: int, size_bytes: int, fsync: bool = True) -> None:
        self.path = path
        self.block_size = block_size
        self.size_bytes = size_bytes
        self.fsync = fsync
        self._fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
        self._lock = threading.Lock()

        actual = os.fstat(self._fd).st_size
        if actual != size_bytes:
            os.ftruncate(self._fd, size_bytes)
            if fsync:
                os.fsync(self._fd)

    def close(self) -> None:
        with self._lock:
            if self._fd >= 0:
                os.close(self._fd)
                self._fd = -1

    def _offset(self, block_index: int) -> int:
        return block_index * self.block_size

    def read_block(self, block_index: int) -> bytes:
        offset = self._offset(block_index)
        data = b""
        with self._lock:
            while len(data) < self.block_size:
                chunk = os.pread(self._fd, self.block_size - len(data), offset + len(data))
                if not chunk:
                    raise OSError(
                        f"short read from disk at block {block_index}: "
                        f"got {len(data)} of {self.block_size} bytes"
                    )
                data += chunk
        return data

    def write_block(self, block_index: int, data: bytes) -> None:
        if len(data) != self.block_size:
            raise ValueError(f"block must be exactly {self.block_size} bytes")
        offset = self._offset(block_index)
        with self._lock:
            written = 0
            while written < self.block_size:
                written += os.pwrite(self._fd, data[written:], offset + written)
            if self.fsync:
                os.fsync(self._fd)

    def write_blocks(self, first_index: int, payload: bytes) -> None:
        """Write consecutive whole blocks in one fsync.

        ``payload`` must be a whole number of blocks.  Used by the in-range
        copy, where the durability barrier is the SQLite commit that follows;
        one fsync for the range is enough because a copy that does not commit
        is reverted from the intent's pre-image at startup.
        """

        if not payload or len(payload) % self.block_size:
            raise ValueError(
                f"payload must be a positive multiple of {self.block_size} bytes"
            )
        offset = self._offset(first_index)
        with self._lock:
            view = memoryview(payload)
            written = 0
            while written < len(payload):
                written += os.pwrite(self._fd, view[written:], offset + written)
            if self.fsync:
                os.fsync(self._fd)
