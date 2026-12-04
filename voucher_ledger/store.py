"""SQLite tables: vouchers, registrations, publications, leases, meta."""
from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from typing import Iterator


class DuplicateNumberError(Exception):
    """A number was claimed/registered by two different transactions."""


class ReceiptConflictError(Exception):
    """The same receipt id arrived with a different payload."""


SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS vouchers (
    number      INTEGER PRIMARY KEY,
    status      TEXT NOT NULL,          -- claimed|committed|cancelled|exposed
    txn_id      TEXT,
    node_id     TEXT,
    lease_id    TEXT,
    epoch       INTEGER,
    exposed_at  TEXT,
    published_at TEXT
);
CREATE TABLE IF NOT EXISTS transactions (
    txn_id TEXT PRIMARY KEY,
    node_id TEXT,
    number INTEGER,
    status TEXT NOT NULL                -- open|cancelled|committed
);
CREATE TABLE IF NOT EXISTS registrations (
    txn_id  TEXT PRIMARY KEY,
    number  INTEGER NOT NULL UNIQUE,    -- business table: one row per number
    payload TEXT
);
CREATE TABLE IF NOT EXISTS publications (
    receipt_id  TEXT PRIMARY KEY,       -- duplicate receipts are absorbed here
    number      INTEGER NOT NULL,
    txn_id      TEXT,
    received_at TEXT
);
CREATE TABLE IF NOT EXISTS leases (
    lease_id  TEXT PRIMARY KEY,
    node_id   TEXT NOT NULL,
    lo        INTEGER NOT NULL,
    hi        INTEGER NOT NULL,
    cursor    INTEGER NOT NULL,         -- coordinator-confirmed consumed prefix
    epoch     INTEGER NOT NULL,
    status    TEXT NOT NULL,            -- active|released|fenced|reclaimed
    expires_at REAL
);
CREATE TABLE IF NOT EXISTS free_ranges (
    lo INTEGER NOT NULL,
    hi INTEGER NOT NULL,
    PRIMARY KEY (lo, hi)
);
"""


class Store:
    def __init__(self, path: str) -> None:
        self.path = path
        self.conn = sqlite3.connect(path, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.executescript(SCHEMA)

    def close(self) -> None:
        self.conn.close()

    @contextmanager
    def tx(self) -> Iterator[sqlite3.Connection]:
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            yield self.conn
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise
        else:
            self.conn.execute("COMMIT")

    # -- meta -----------------------------------------------------------
    def get_meta(self, key: str, default: int = 0) -> int:
        row = self.conn.execute("SELECT v FROM meta WHERE k=?", (key,)).fetchone()
        return int(row["v"]) if row else default

    def set_meta(self, key: str, value: int) -> None:
        self.conn.execute(
            "INSERT INTO meta(k,v) VALUES(?,?) "
            "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
            (key, str(int(value))),
        )

    # -- vouchers -------------------------------------------------------
    def voucher(self, number: int):
        return self.conn.execute(
            "SELECT * FROM vouchers WHERE number=?", (number,)
        ).fetchone()

    def expose_number(self, number: int, txn_id: str | None) -> None:
        """Idempotently mark a committed voucher as externally shown."""
        row = self.voucher(number)
        if row is None:
            raise DuplicateNumberError(f"cannot expose unknown number {number}")
        if row["status"] not in ("committed", "exposed"):
            raise DuplicateNumberError(
                f"number {number} is {row['status']}, not exposable"
            )
        if txn_id is not None and row["txn_id"] != txn_id:
            raise DuplicateNumberError(
                f"number {number} belongs to {row['txn_id']}, not {txn_id}"
            )
        now = _now()
        self.conn.execute(
            "UPDATE vouchers SET status='exposed', exposed_at=COALESCE(exposed_at,?) "
            "WHERE number=? AND status IN ('committed','exposed')",
            (now, number),
        )

    def cancel_number(self, number: int, txn_id: str) -> None:
        row = self.voucher(number)
        if row is None:
            return
        if row["status"] == "exposed":
            raise DuplicateNumberError(
                f"number {number} was exposed and can never be reused"
            )
        if row["txn_id"] != txn_id:
            raise DuplicateNumberError(f"number {number} not owned by {txn_id}")
        if row["status"] != "exposed":
            self.conn.execute(
                "UPDATE vouchers SET status='cancelled' WHERE number=?", (number,)
            )

    # -- registrations (the "other table") ------------------------------
    def register(self, txn_id: str, number: int, payload: str) -> bool:
        try:
            self.conn.execute(
                "INSERT INTO registrations(txn_id, number, payload) VALUES(?,?,?)",
                (txn_id, number, payload),
            )
            return True
        except sqlite3.IntegrityError as exc:
            row = self.conn.execute(
                "SELECT txn_id, number FROM registrations WHERE txn_id=? OR number=?",
                (txn_id, number),
            ).fetchone()
            if row is not None and row["txn_id"] == txn_id and row["number"] == number:
                return False  # identical replay: idempotent
            raise DuplicateNumberError(
                f"number {number} already registered by {row['txn_id'] if row else '?'}"
            ) from exc

    def registration(self, number: int):
        return self.conn.execute(
            "SELECT * FROM registrations WHERE number=?", (number,)
        ).fetchone()

    # -- publications ---------------------------------------------------
    def apply_receipt(self, receipt_id: str, number: int, txn_id: str | None) -> bool:
        """Apply a publication acknowledgement; duplicates are no-ops."""
        prev = self.conn.execute(
            "SELECT * FROM publications WHERE receipt_id=?", (receipt_id,)
        ).fetchone()
        if prev is not None:
            if int(prev["number"]) != int(number) or (
                txn_id is not None and prev["txn_id"] != txn_id
            ):
                raise ReceiptConflictError(
                    f"receipt {receipt_id} replayed with a different payload"
                )
            return False
        self.conn.execute(
            "INSERT INTO publications(receipt_id, number, txn_id, received_at) "
            "VALUES(?,?,?,?)",
            (receipt_id, int(number), txn_id, _now()),
        )
        self.conn.execute(
            "UPDATE vouchers SET status='published' "
            "WHERE number=? AND status IN ('exposed','published')",
            (number,),
        )
        return True

    def published_number(self, number: int) -> bool:
        row = self.conn.execute(
            "SELECT status FROM vouchers WHERE number=?", (number,)
        ).fetchone()
        return row is not None and row["status"] in ("exposed", "published")

    # -- leases ---------------------------------------------------------
    def put_lease(self, *args) -> None:  # lease_id,node,lo,hi,cursor,epoch,status,exp
        self.conn.execute(
            "INSERT INTO leases(lease_id,node_id,lo,hi,cursor,epoch,status,expires_at) "
            "VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(lease_id) DO UPDATE SET "
            "cursor=excluded.cursor, status=excluded.status, expires_at=excluded.expires_at",
            args,
        )

    def get_lease(self, lease_id: str):
        return self.conn.execute(
            "SELECT * FROM leases WHERE lease_id=?", (lease_id,)
        ).fetchone()

    def lease_covering(self, number: int):
        return self.conn.execute(
            "SELECT * FROM leases WHERE lo<=? AND hi>=? ORDER BY epoch DESC LIMIT 1",
            (number, number),
        ).fetchone()

    def set_lease_status(self, lease_id: str, status: str, cursor: int | None = None):
        if cursor is None:
            self.conn.execute(
                "UPDATE leases SET status=? WHERE lease_id=?", (status, lease_id)
            )
        else:
            self.conn.execute(
                "UPDATE leases SET status=?, cursor=MAX(cursor,?) WHERE lease_id=?",
                (status, int(cursor), lease_id),
            )

    def max_lease_hi(self) -> int:
        row = self.conn.execute("SELECT MAX(hi) AS m FROM leases").fetchone()
        return int(row["m"] or 0)

    def add_free_range(self, lo: int, hi: int) -> None:
        self.conn.execute(
            "INSERT OR IGNORE INTO free_ranges(lo,hi) VALUES(?,?)", (lo, hi)
        )

    def take_free_range(self, size: int) -> tuple[int, int] | None:
        """Lowest suitable free range; split off exactly `size` numbers."""
        row = self.conn.execute(
            "SELECT lo,hi FROM free_ranges WHERE hi-lo+1>=? ORDER BY lo LIMIT 1",
            (size,),
        ).fetchone()
        if row is None:
            return None
        lo, hi = int(row["lo"]), int(row["hi"])
        self.conn.execute("DELETE FROM free_ranges WHERE lo=? AND hi=?", (lo, hi))
        if lo + size <= hi:
            self.conn.execute(
                "INSERT INTO free_ranges(lo,hi) VALUES(?,?)", (lo + size, hi)
            )
        return lo, lo + size - 1


def _now() -> str:
    import datetime

    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def dict_factory(cursor, row):
    return {d[0]: row[i] for i, d in enumerate(cursor.description)}
