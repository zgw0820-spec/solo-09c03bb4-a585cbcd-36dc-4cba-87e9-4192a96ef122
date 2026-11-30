"""SQLite-backed record of which blocks have landed on the restore disk."""

from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path

from .errors import ConfigurationError

# A two-phase in-range copy records its intent here before touching the disk
# and deletes the row in the same transaction that lands the target blocks.
# The record carries a pre-image of the target blocks that were landed before
# the copy, which is what a restart uses to revert an uncommitted copy.
COPY_INTENT_TAG = "copy_intent"


class StateStore:
    """Durable per-block state.

    A row in ``blocks`` means "this block's current bytes are valid on the
    restore disk".  The generation/source columns are diagnostic: they make it
    possible to tell whether the last writer was a client write or a backfill
    and to observe ordering after a restart.
    """

    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        self._lock = threading.RLock()
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(
            self.path,
            timeout=30.0,
            check_same_thread=False,
            isolation_level=None,  # explicit autocommit; every statement commits
        )
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.execute("PRAGMA busy_timeout=30000")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS meta (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
            """
        )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS blocks (
                block_id   INTEGER PRIMARY KEY,
                generation INTEGER NOT NULL,
                source     TEXT NOT NULL
                           CHECK (source IN ('write', 'backfill', 'copy', 'copy-rollback')),
                updated_at TEXT NOT NULL
            )
            """
        )

    def close(self) -> None:
        with self._lock:
            try:
                self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            except sqlite3.Error:
                pass
            self._conn.close()

    # -- transactions -----------------------------------------------------
    @property
    def in_transaction(self) -> bool:
        return self._conn.in_transaction

    def begin_immediate(self) -> None:
        """Take SQLite's write lock for an explicit multi-statement unit.

        ``BEGIN IMMEDIATE`` serialises writers across connections/processes
        from the first statement, so the copy-intent check-then-write sequence
        cannot interleave with another copy's commit.
        """

        with self._lock:
            if self._conn.in_transaction:
                raise RuntimeError("a write transaction is already open")
            self._conn.execute("BEGIN IMMEDIATE")

    def commit(self) -> None:
        with self._lock:
            self._conn.execute("COMMIT")

    def rollback(self) -> None:
        with self._lock:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")

    # -- metadata ---------------------------------------------------------
    def get_meta(self, key: str) -> str | None:
        with self._lock:
            row = self._conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return row[0] if row else None

    def set_meta(self, key: str, value: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO meta(key, value) VALUES(?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, value),
            )

    def delete_meta(self, key: str) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM meta WHERE key = ?", (key,))

    # -- block state ------------------------------------------------------
    def is_landed(self, block_id: int) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM blocks WHERE block_id = ?", (block_id,)
            ).fetchone()
        return row is not None

    def mark_landed(self, block_id: int, source: str) -> None:
        if source not in {"write", "backfill", "copy", "copy-rollback"}:
            raise ValueError(f"invalid block source: {source}")
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO blocks(block_id, generation, source, updated_at)
                VALUES(?, 1, ?, ?)
                ON CONFLICT(block_id) DO UPDATE SET
                    generation = blocks.generation + 1,
                    source = excluded.source,
                    updated_at = excluded.updated_at
                """,
                (block_id, source, _utcnow()),
            )

    def count_landed(self) -> int:
        with self._lock:
            return int(self._conn.execute("SELECT COUNT(*) FROM blocks").fetchone()[0])


    def landed_in_range(self, start: int, end: int) -> set[int]:
        """Landed block IDs in ``[start, end)`` (bounded memory per batch)."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT block_id FROM blocks WHERE block_id >= ? AND block_id < ?",
                (start, end),
            ).fetchall()
        return {int(row[0]) for row in rows}

    def block_meta(self, block_id: int) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT block_id, generation, source, updated_at FROM blocks WHERE block_id = ?",
                (block_id,),
            ).fetchone()
        if row is None:
            return None
        return {
            "block": int(row[0]),
            "generation": int(row[1]),
            "source": row[2],
            "updated_at": row[3],
        }

    # -- in-range copy intent (crash recovery) ----------------------------
    def write_copy_intent(self, record: dict) -> None:
        """Persist the copy's ranges before any target byte is written.

        Uses the store's own meta table so the intent is committed by the same
        SQLite database (same journal, same fsync policy) as the landed rows
        that ultimately supersede it.
        """

        with self._lock:
            self._conn.execute(
                "INSERT INTO meta(key, value) VALUES(?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (COPY_INTENT_TAG, json.dumps(record, sort_keys=True)),
            )

    def read_copy_intent(self) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT value FROM meta WHERE key = ?", (COPY_INTENT_TAG,)
            ).fetchone()
        if row is None:
            return None
        try:
            record = json.loads(row[0])
            int(record["src_block"])
            int(record["dst_block"])
            int(record["count"])
            if record.get("generation") is None:
                return None
            pre = record.get("pre_image") or {}
            if not isinstance(pre, dict):
                raise ValueError("pre_image must be a mapping")
            for key, value in pre.items():
                int(key)
                bytes.fromhex(value)
            return record
        except (ValueError, KeyError, TypeError):
            raise ConfigurationError(
                "stored copy intent is corrupt; refusing to guess which blocks "
                "a crashed copy may have written"
            ) from None

    def clear_copy_intent(self) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM meta WHERE key = ?", (COPY_INTENT_TAG,))


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")
