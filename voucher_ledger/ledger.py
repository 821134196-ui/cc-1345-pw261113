"""In-process miniature voucher ledger: leases, write-ahead commits, recovery.

Design in one paragraph
-----------------------
A coordinator hands out *ranges* of monotone voucher numbers as leases.  A
lease carries an epoch; every mutation the coordinator accepts is first
appended to a CRC-protected WAL and fsynced, then applied to SQLite and marked
with the WAL sequence number in the same SQLite transaction.  Replaying the
WAL from that mark reconstructs the state after any crash.  Numbers that have
been *exposed* (shown to the outside world) are terminal: exposure is recorded
in the WAL before the number is returned, and no path ever puts an exposed
number back into circulation.  A lease whose node stops heartbeating is
fenced; the part of the range the coordinator has not seen a commit for is
burnt as a hole rather than reissued, because the coordinator cannot prove the
missing node did not show those numbers.  Publication receipts are idempotent
by receipt id, so duplicate or partially redelivered receipts after a restore
from an old snapshot cannot move a number twice.
"""
from __future__ import annotations

import os
import shutil
import sqlite3
import threading
from dataclasses import dataclass
from typing import Callable, Optional

from .store import DuplicateNumberError, ReceiptConflictError, Store
from .wal import Wal


class LedgerError(Exception):
    """Base class for ledger failures."""


class LinkDown(LedgerError):
    """The node cannot reach the coordinator right now."""


class FencedError(LedgerError):
    """The lease has been fenced; its numbers may no longer be used."""


class TxnRejected(LedgerError):
    """The coordinator refuses this transaction (cancelled, wrong owner, ...)."""


class AlreadyExposed(LedgerError):
    """A number was shown externally and can never be granted again."""


class SimClock:
    """Deterministic clock for tests and the in-process simulation."""

    def __init__(self, start: float = 1000.0) -> None:
        self._t = float(start)

    def now(self) -> float:
        return self._t

    def advance(self, seconds: float) -> float:
        self._t += float(seconds)
        return self._t


@dataclass
class Lease:
    lease_id: str
    node_id: str
    lo: int
    hi: int
    epoch: int
    expires_at: float
    cursor: int = 0  # coordinator-confirmed high-water of commits
    status: str = "active"


@dataclass
class Txn:
    txn_id: str
    node_id: str
    number: int
    lease_id: Optional[str]
    epoch: Optional[int]
    payload: str
    mode: str
    state: str = "open"  # open|committed|cancelled|exposed
    receipt_id: Optional[str] = None


@dataclass
class NodeStats:
    alloc_rpc: int = 0
    alloc_wait: float = 0.0
    total_rpc: int = 0
    total_wait: float = 0.0
    local_durable_writes: int = 0


def _set_meta(c: sqlite3.Connection, key: str, value: int) -> None:
    c.execute(
        "INSERT INTO meta(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
        (key, str(int(value))),
    )


def _get_meta(c: sqlite3.Connection, key: str, default: int = 0) -> int:
    row = c.execute("SELECT v FROM meta WHERE k=?", (key,)).fetchone()
    return int(row["v"]) if row else default


def _add_free_range(c: sqlite3.Connection, lo: int, hi: int) -> None:
    """Merge [lo,hi] into the free pool, coalescing overlaps/adjacency."""
    if lo > hi:
        return
    ranges = [
        (int(r["lo"]), int(r["hi"]))
        for r in c.execute(
            "SELECT lo,hi FROM free_ranges WHERE hi>=? AND lo<=? ORDER BY lo",
            (lo - 1, hi + 1),
        ).fetchall()
    ]
    for r_lo, r_hi in ranges:
        c.execute("DELETE FROM free_ranges WHERE lo=? AND hi=?", (r_lo, r_hi))
        lo, hi = min(lo, r_lo), max(hi, r_hi)
    c.execute("INSERT INTO free_ranges(lo,hi) VALUES(?,?)", (lo, hi))


class LedgerServer:
    """Coordinator: leases, transaction durability, publication receipts."""

    RECORD_TYPES = {
        "lease.grant",
        "lease.renew",
        "lease.release",
        "lease.fence",
        "txn.begin",
        "txn.commit",
        "txn.cancel",
        "number.expose",
    }

    def __init__(
        self,
        db_path: str,
        wal_path: str,
        clock: Optional[SimClock] = None,
        lease_ttl: float = 30.0,
        fsync: bool = True,
    ) -> None:
        self.db_path = db_path
        self.wal_path = wal_path
        self.clock = clock or SimClock()
        self.lease_ttl = float(lease_ttl)
        self.store = Store(db_path)
        self.wal = Wal(wal_path, fsync=fsync)
        self.lock = threading.RLock()
        self.stats = {"wal_appends": 0, "receipts_applied": 0, "receipt_dups": 0}
        self._recover()

    # -- recovery -------------------------------------------------------
    def _recover(self) -> None:
        with self.lock:
            self.wal.truncate_damaged_tail()
            applied = self.store.get_meta("applied_seq")
            for rec in self.wal.records_since(applied):
                self._apply_one(rec)

    def _apply_one(self, rec: dict) -> None:
        with self.store.tx() as c:
            if _get_meta(c, "applied_seq") >= int(rec["seq"]):
                return
            self._dispatch(c, rec)
            _set_meta(c, "applied_seq", int(rec["seq"]))

    def _advance(self, rtype: str, **data) -> dict:
        with self.lock:
            rec = self.wal.append(rtype, **data)
            self.stats["wal_appends"] += 1
            self._apply_one(rec)
            return rec

    def _dispatch(self, c: sqlite3.Connection, rec: dict) -> None:
        t, d = rec["type"], rec["data"]
        if t == "lease.grant":
            self._apply_grant(c, d)
        elif t == "lease.renew":
            c.execute(
                "UPDATE leases SET expires_at=? WHERE lease_id=?",
                (d["expires_at"], d["lease_id"]),
            )
        elif t == "lease.release":
            c.execute(
                "UPDATE leases SET status='released', cursor=MAX(cursor,?) "
                "WHERE lease_id=?",
                (d["cursor"], d["lease_id"]),
            )
            _add_free_range(c, d["tail_lo"], d["tail_hi"])
            _set_meta(c, "tail_end", max(_get_meta(c, "tail_end"), int(d["tail_hi"])))
        elif t == "lease.fence":
            c.execute(
                "UPDATE leases SET status='fenced' WHERE lease_id=?",
                (d["lease_id"],),
            )
            _set_meta(
                c, "tail_end",
                max(_get_meta(c, "tail_end"), int(d.get("burned_hi", 0))),
            )
        elif t == "txn.begin":
            self._apply_begin(c, d)
        elif t == "txn.commit":
            self._apply_commit(c, d)
        elif t == "txn.cancel":
            self._apply_cancel(c, d)
        elif t == "number.expose":
            self._apply_expose(c, d)
        else:  # pragma: no cover - defensive
            raise LedgerError(f"unknown WAL record type {t}")

    def _apply_grant(self, c: sqlite3.Connection, d: dict) -> None:
        row = c.execute(
            "SELECT cursor FROM leases WHERE lease_id=?", (d["lease_id"],)
        ).fetchone()
        if row is None:
            c.execute(
                "INSERT INTO leases(lease_id,node_id,lo,hi,cursor,epoch,status,"
                "expires_at) VALUES(?,?,?,?,?,?,?,?)",
                (
                    d["lease_id"],
                    d["node_id"],
                    d["lo"],
                    d["hi"],
                    d.get("cursor", 0),
                    d["epoch"],
                    "active",
                    d["expires_at"],
                ),
            )
        else:
            c.execute(
                "UPDATE leases SET node_id=?, lo=?, hi=?, cursor=MAX(cursor,?), "
                "epoch=?, status='active', expires_at=? WHERE lease_id=?",
                (
                    d["node_id"],
                    d["lo"],
                    d["hi"],
                    d.get("cursor", 0),
                    d["epoch"],
                    d["expires_at"],
                    d["lease_id"],
                ),
            )
        if d.get("source_lo") is not None:
            c.execute(
                "DELETE FROM free_ranges WHERE lo=? AND hi=?",
                (d["source_lo"], d["source_hi"]),
            )
            if d.get("remainder_lo") is not None:
                c.execute(
                    "INSERT OR IGNORE INTO free_ranges(lo,hi) VALUES(?,?)",
                    (d["remainder_lo"], d["remainder_hi"]),
                )
        _set_meta(c, "high_water", max(_get_meta(c, "high_water"), int(d["hi"])))
        _set_meta(c, "epoch", max(_get_meta(c, "epoch"), int(d["epoch"])))
    def _apply_begin(self, c: sqlite3.Connection, d: dict) -> None:
        c.execute(
            "INSERT OR IGNORE INTO transactions(txn_id,node_id,number,status) "
            "VALUES(?,?,?,'open')",
            (d["txn_id"], d["node_id"], d["number"]),
        )
        row = c.execute(
            "SELECT status FROM vouchers WHERE number=?", (d["number"],)
        ).fetchone()
        if row is None:
            c.execute(
                "INSERT INTO vouchers(number,status,txn_id,node_id,epoch) "
                "VALUES(?,?,?,?,?)",
                (d["number"], "claimed", d["txn_id"], d["node_id"], d.get("epoch")),
            )
        if d.get("from_new_number"):
            _set_meta(
                c, "high_water", max(_get_meta(c, "high_water"), int(d["number"]))
            )
        if d.get("source_lo") is not None:
            c.execute(
                "DELETE FROM free_ranges WHERE lo=? AND hi=?",
                (d["source_lo"], d["source_hi"]),
            )
            if d.get("remainder_lo") is not None:
                c.execute(
                    "INSERT OR IGNORE INTO free_ranges(lo,hi) VALUES(?,?)",
                    (d["remainder_lo"], d["remainder_hi"]),
                )

    def _apply_commit(self, c: sqlite3.Connection, d: dict) -> None:
        row = c.execute(
            "SELECT txn_id FROM registrations WHERE number=?", (d["number"],)
        ).fetchone()
        if row is not None:
            if row["txn_id"] == d["txn_id"]:
                return
            raise DuplicateNumberError(
                f"WAL replay: number {d['number']} already registered by "
                f"{row['txn_id']}"
            )
        c.execute(
            "INSERT INTO registrations(txn_id,number,payload) VALUES(?,?,?)",
            (d["txn_id"], int(d["number"]), d.get("payload", "")),
        )
        c.execute(
            "INSERT OR IGNORE INTO transactions(txn_id,node_id,number,status) "
            "VALUES(?,?,?,'committed')",
            (d["txn_id"], d.get("node_id"), int(d["number"])),
        )
        c.execute(
            "UPDATE transactions SET status='committed' WHERE txn_id=?",
            (d["txn_id"],),
        )
        vrow = c.execute(
            "SELECT status FROM vouchers WHERE number=?", (d["number"],)
        ).fetchone()
        if vrow is None:
            c.execute(
                "INSERT INTO vouchers(number,status,txn_id,node_id,lease_id,epoch) "
                "VALUES(?,?,?,?,?,?)",
                (
                    d["number"],
                    "committed",
                    d["txn_id"],
                    d.get("node_id"),
                    d.get("lease_id"),
                    d.get("epoch"),
                ),
            )
        elif vrow["status"] in ("claimed", "committed"):
            c.execute(
                "UPDATE vouchers SET status='committed', txn_id=?, node_id=?, "
                "lease_id=?, epoch=? WHERE number=?",
                (
                    d["txn_id"],
                    d.get("node_id"),
                    d.get("lease_id"),
                    d.get("epoch"),
                    d["number"],
                ),
            )
        if d.get("lease_id"):
            c.execute(
                "UPDATE leases SET cursor=MAX(cursor,?) WHERE lease_id=?",
                (int(d["number"]), d["lease_id"]),
            )

    def _apply_cancel(self, c: sqlite3.Connection, d: dict) -> None:
        c.execute(
            "UPDATE transactions SET status='cancelled' WHERE txn_id=?",
            (d["txn_id"],),
        )
        row = c.execute(
            "SELECT status FROM vouchers WHERE number=?", (d["number"],)
        ).fetchone()
        if row is not None and row["status"] == "claimed":
            c.execute(
                "UPDATE vouchers SET status='cancelled' WHERE number=?",
                (d["number"],),
            )
        elif row is None:
            # Range-mode claims are durable only on the node until they reach
            # the coordinator.  A cancellation still has to leave a tombstone,
            # otherwise the same number could be committed later.
            c.execute(
                "INSERT INTO vouchers(number,status,txn_id,node_id,lease_id,epoch) "
                "VALUES(?,?,?,?,?,?)",
                (
                    d["number"],
                    "cancelled",
                    d["txn_id"],
                    d.get("node_id"),
                    d.get("lease_id"),
                    d.get("epoch"),
                ),
            )
        if d.get("recycle"):
            _add_free_range(c, int(d["number"]), int(d["number"]))

    def _apply_expose(self, c: sqlite3.Connection, d: dict) -> None:
        row = c.execute(
            "SELECT status, txn_id FROM vouchers WHERE number=?", (d["number"],)
        ).fetchone()
        if row is None:
            raise LedgerError(
                f"WAL replay: cannot expose uncommitted number {d['number']}"
            )
        if row["status"] not in ("committed", "exposed", "published"):
            raise AlreadyExposed(
                f"WAL replay: number {d['number']} is {row['status']}"
            )
        if d.get("txn_id") is not None and row["txn_id"] != d["txn_id"]:
            raise DuplicateNumberError(
                f"WAL replay: number {d['number']} belongs to {row['txn_id']}"
            )
        if row["status"] in ("committed", "exposed"):
            c.execute(
                "UPDATE vouchers SET status='exposed', "
                "exposed_at=COALESCE(exposed_at,?) WHERE number=?",
                (d["exposed_at"], d["number"]),
            )

    # -- coordinator API (called by nodes) ------------------------------
    def grant(self, node_id: str, size: int) -> dict:
        if size <= 0:
            raise LedgerError("lease size must be positive")
        with self.lock:
            epoch = _get_meta(self.store.conn, "epoch") + 1
            lease_id = f"L{epoch}"
            free = self.store.conn.execute(
                "SELECT lo,hi FROM free_ranges WHERE hi-lo+1>=? ORDER BY lo LIMIT 1",
                (size,),
            ).fetchone()
            source_lo = source_hi = rem_lo = rem_hi = None
            if free is not None:
                source_lo, source_hi = int(free["lo"]), int(free["hi"])
                lo = source_lo
                hi = lo + size - 1
                if lo + size <= source_hi:
                    rem_lo, rem_hi = lo + size, source_hi
            else:
                hw = max(self.store.get_meta("high_water"), self.store.get_meta("tail_end"))
                lo, hi = hw + 1, hw + size
            expires = self.clock.now() + self.lease_ttl
            self._advance(
                "lease.grant",
                lease_id=lease_id,
                node_id=node_id,
                lo=lo,
                hi=hi,
                epoch=epoch,
                expires_at=expires,
                cursor=0,
                source_lo=source_lo,
                source_hi=source_hi,
                remainder_lo=rem_lo,
                remainder_hi=rem_hi,
            )
            return {
                "lease_id": lease_id,
                "node_id": node_id,
                "lo": lo,
                "hi": hi,
                "epoch": epoch,
                "expires_at": expires,
            }

    def renew(self, lease_id: str, epoch: int) -> float:
        with self.lock:
            row = self.store.get_lease(lease_id)
            if row is None or row["epoch"] != epoch:
                raise FencedError(f"lease {lease_id} epoch mismatch")
            if row["status"] != "active":
                raise FencedError(f"lease {lease_id} is {row['status']}")
            expires = self.clock.now() + self.lease_ttl
            self._advance(
                "lease.renew", lease_id=lease_id, epoch=epoch, expires_at=expires
            )
            return expires

    def release(self, lease_id: str, epoch: int, cursor: int) -> None:
        """Node voluntarily gives back everything above its local cursor."""
        with self.lock:
            row = self.store.get_lease(lease_id)
            if row is None or row["epoch"] != epoch:
                raise FencedError(f"lease {lease_id} epoch mismatch")
            if row["status"] != "active":
                raise FencedError(f"lease {lease_id} is {row['status']}")
            cursor = min(max(int(cursor), int(row["cursor"])), int(row["hi"]))
            tail_lo = cursor + 1
            tail_hi = int(row["hi"])
            self._advance(
                "lease.release",
                lease_id=lease_id,
                epoch=epoch,
                cursor=cursor,
                tail_lo=tail_lo,
                tail_hi=tail_hi,
            )

    def fence_expired(self) -> list[str]:
        """Fence active leases past their deadline; burn unconfirmed tails."""
        with self.lock:
            fenced = []
            now = self.clock.now()
            rows = self.store.conn.execute(
                "SELECT * FROM leases WHERE status='active' AND expires_at<=?",
                (now,),
            ).fetchall()
            for row in rows:
                cursor = int(row["cursor"])
                self._advance(
                    "lease.fence",
                    lease_id=row["lease_id"],
                    epoch=int(row["epoch"]),
                    burned_lo=cursor + 1,
                    burned_hi=int(row["hi"]),
                )
                fenced.append(row["lease_id"])
            return fenced

    def claim_sync(
        self, txn_id: str, node_id: str, payload: str
    ) -> dict:
        """Per-sync issuance: one coordinator round trip per number."""
        with self.lock:
            existing = self.store.conn.execute(
                "SELECT number,status FROM transactions WHERE txn_id=?", (txn_id,)
            ).fetchone()
            if existing is not None:
                raise TxnRejected(f"transaction {txn_id} already exists")
            free = self.store.conn.execute(
                "SELECT lo,hi FROM free_ranges ORDER BY lo LIMIT 1"
            ).fetchone()
            source_lo = source_hi = rem_lo = rem_hi = None
            from_new = False
            if free is not None:
                source_lo, source_hi = int(free["lo"]), int(free["hi"])
                number = source_lo
                if number + 1 <= source_hi:
                    rem_lo, rem_hi = number + 1, source_hi
            else:
                number = max(
                    self.store.get_meta("high_water"), self.store.get_meta("tail_end")
                ) + 1
                from_new = True
                order = self.store.conn.execute(
                    "SELECT MAX(cursor) AS m FROM leases WHERE status='active'"
                ).fetchone()
                floor = int(order["m"] or 0)
                if floor >= number:
                    # Never hand out anything near a live lease's range: the
                    # node may still commit from its local tail unverified.
                    number = max(number, floor + 1)
            self._advance(
                "txn.begin",
                txn_id=txn_id,
                node_id=node_id,
                number=number,
                payload=payload,
                mode="sync",
                from_new_number=from_new,
                source_lo=source_lo,
                source_hi=source_hi,
                remainder_lo=rem_lo,
                remainder_hi=rem_hi,
            )
            return {"number": number}

    def commit_txn(
        self,
        txn_id: str,
        number: int,
        node_id: str,
        payload: str,
        lease_id: Optional[str] = None,
        epoch: Optional[int] = None,
    ) -> None:
        with self.lock:
            number = int(number)
            if lease_id is not None:
                row = self.store.get_lease(lease_id)
                if row is None or row["epoch"] != epoch:
                    raise FencedError(f"lease {lease_id} epoch mismatch")
                if row["status"] != "active":
                    raise FencedError(f"lease {lease_id} is {row['status']}")
                if not (int(row["lo"]) <= number <= int(row["hi"])):
                    raise FencedError(
                        f"number {number} is outside lease {lease_id}"
                    )
            else:
                trow = self.store.conn.execute(
                    "SELECT * FROM transactions WHERE txn_id=?", (txn_id,)
                ).fetchone()
                if trow is None:
                    raise TxnRejected(f"unknown transaction {txn_id}")
                if trow["status"] != "open":
                    raise TxnRejected(f"transaction {txn_id} is {trow['status']}")
                if int(trow["number"]) != number:
                    raise TxnRejected(f"transaction {txn_id} holds another number")
            vrow = self.store.voucher(number)
            if vrow is not None and vrow["status"] in (
                "cancelled",
                "exposed",
                "published",
            ):
                raise AlreadyExposed(f"number {number} is {vrow['status']}")
            if lease_id is not None and vrow is not None and vrow["status"] == "committed":
                if vrow["txn_id"] == txn_id:
                    return  # idempotent re-commit of the same transaction
                raise DuplicateNumberError(
                    f"number {number} already committed by {vrow['txn_id']}"
                )
            reg = self.store.registration(number)
            if reg is not None:
                raise DuplicateNumberError(
                    f"number {number} already registered by {reg['txn_id']}"
                )
            self._advance(
                "txn.commit",
                txn_id=txn_id,
                node_id=node_id,
                number=number,
                payload=payload,
                lease_id=lease_id,
                epoch=epoch,
            )

    def cancel_txn(
        self,
        txn_id: str,
        number: int,
        node_id: str,
        lease_id: Optional[str] = None,
        epoch: Optional[int] = None,
    ) -> None:
        with self.lock:
            number = int(number)
            if self.store.published_number(number):
                raise AlreadyExposed(f"number {number} was exposed")
            reg = self.store.registration(number)
            if reg is not None:
                raise TxnRejected(f"number {number} is already registered")
            vrow = self.store.voucher(number)
            if vrow is not None and vrow["status"] in (
                "committed",
                "cancelled",
                "exposed",
                "published",
            ):
                raise AlreadyExposed(f"number {number} is {vrow['status']}")
            if lease_id is not None:
                row = self.store.get_lease(lease_id)
                if row is None or row["epoch"] != epoch or row["status"] != "active":
                    raise FencedError(f"lease {lease_id} is not active")
                if not (int(row["lo"]) <= number <= int(row["hi"])):
                    raise FencedError(
                        f"number {number} is outside lease {lease_id}"
                    )
            self._advance(
                "txn.cancel",
                txn_id=txn_id,
                node_id=node_id,
                number=number,
                lease_id=lease_id,
                epoch=epoch,
                recycle=False,  # cancelled numbers stay holes, by policy
            )

    def fence_node(self, node_id: str) -> int:
        """Declare a per-sync node dead: its open claims become holes."""
        with self.lock:
            rows = self.store.conn.execute(
                "SELECT txn_id,number FROM transactions "
                "WHERE node_id=? AND status='open'",
                (node_id,),
            ).fetchall()
            for row in rows:
                self._advance(
                    "txn.cancel",
                    txn_id=row["txn_id"],
                    node_id=node_id,
                    number=int(row["number"]),
                    recycle=False,
                )
            # A node that held a range lease is fenced the same way the clock
            # path would fence it.
            lrows = self.store.conn.execute(
                "SELECT lease_id,epoch,cursor,hi FROM leases "
                "WHERE node_id=? AND status='active'",
                (node_id,),
            ).fetchall()
            for row in lrows:
                self._advance(
                    "lease.fence",
                    lease_id=row["lease_id"],
                    epoch=int(row["epoch"]),
                    burned_lo=int(row["cursor"]) + 1,
                    burned_hi=int(row["hi"]),
                )
            return len(rows) + len(lrows)

    def expose(self, number: int, txn_id: str) -> None:
        """Irreversibly mark a number as externally shown.  WAL-first."""
        with self.lock:
            number = int(number)
            vrow = self.store.voucher(number)
            if vrow is None:
                raise TxnRejected(f"number {number} was never committed")
            if vrow["status"] not in ("committed", "exposed", "published"):
                raise TxnRejected(f"number {number} is {vrow['status']}")
            if vrow["txn_id"] != txn_id:
                raise DuplicateNumberError(
                    f"number {number} belongs to {vrow['txn_id']}, not {txn_id}"
                )
            if vrow["status"] in ("exposed", "published"):
                return
            if vrow["status"] != "committed":
                raise TxnRejected(f"number {number} is {vrow['status']}")
            self._advance(
                "number.expose",
                number=number,
                txn_id=txn_id,
                exposed_at=str(self.clock.now()),
            )

    def publish(self, receipt_id: str, number: int, txn_id: Optional[str] = None) -> bool:
        """Apply an external publication receipt.  Duplicates are absorbed.

        Receipts deliberately live only in SQLite, not the WAL: a restore from
        an older snapshot may therefore see only part of them and must tolerate
        the rest being redelivered.
        """
        with self.lock:
            try:
                applied = self.store.apply_receipt(receipt_id, number, txn_id)
            except ReceiptConflictError:
                raise
            if applied:
                self.stats["receipts_applied"] += 1
            else:
                self.stats["receipt_dups"] += 1
            return applied

    # -- accounting -----------------------------------------------------
    def published_number(self, number: int) -> bool:
        return self.store.published_number(number)

    def state(self) -> dict:
        with self.lock:
            hw = self.store.get_meta("high_water")
            free = sum(
                int(r["hi"]) - int(r["lo"]) + 1
                for r in self.store.conn.execute(
                    "SELECT lo,hi FROM free_ranges"
                ).fetchall()
            )
            registered = self.store.conn.execute(
                "SELECT COUNT(*) AS n FROM registrations"
            ).fetchone()["n"]
            exposed = self.store.conn.execute(
                "SELECT COUNT(*) AS n FROM vouchers "
                "WHERE status IN ('exposed','published')"
            ).fetchone()["n"]
            published = self.store.conn.execute(
                "SELECT COUNT(*) AS n FROM vouchers WHERE status='published'"
            ).fetchone()["n"]
            leases = [
                dict(r)
                for r in self.store.conn.execute(
                    "SELECT lease_id,node_id,lo,hi,cursor,epoch,status "
                    "FROM leases ORDER BY epoch"
                ).fetchall()
            ]
            # Numbers still held by an active lease are neither holes nor
            # reusable yet: subtract the part of each range above its
            # coordinator-confirmed cursor.  What remains is consumed or
            # in-flight but unaccounted for, i.e. a real hole.
            lease_remaining = sum(
                max(0, int(r["hi"]) - int(r["cursor"]))
                for r in self.store.conn.execute(
                    "SELECT hi, cursor FROM leases WHERE status='active'"
                ).fetchall()
            )
            return {
                "high_water": hw,
                "free_total": free,
                "registered": registered,
                "exposed": exposed,
                "published": published,
                "holes": hw - free - registered - lease_remaining,
                "leases": leases,
            }

    def close(self) -> None:
        with self.lock:
            self.store.close()
            self.wal.close()

    # -- snapshots / disaster recovery ----------------------------------
    def snapshot(self, path: str) -> str:
        """Consistent copy of the SQLite state (WAL stops at applied_seq)."""
        with self.lock:
            if os.path.exists(path):
                os.remove(path)
            dst = sqlite3.connect(path)
            try:
                self.store.conn.backup(dst)
            finally:
                dst.close()
            return path

    @classmethod
    def restore(
        cls,
        snapshot_path: str,
        wal_path: str,
        work_path: str,
        **kwargs,
    ) -> "LedgerServer":
        """Rebuild a coordinator from an old snapshot plus the WAL archive."""
        shutil.copyfile(snapshot_path, work_path)
        return cls(work_path, wal_path, **kwargs)


class Node:
    """A participant that reserves ranges (range mode) or calls per claim."""

    def __init__(
        self,
        node_id: str,
        server: LedgerServer,
        mode: str = "range",
        lease_size: int = 64,
        latency: float = 0.0,
        journal_path: Optional[str] = None,
    ) -> None:
        if mode not in ("range", "sync"):
            raise ValueError("mode must be 'range' or 'sync'")
        self.node_id = node_id
        self.server = server
        self.mode = mode
        self.lease_size = lease_size
        self.latency = latency
        self.online = True
        self.stats = NodeStats()
        self._seq = 0
        self._lease: Optional[Lease] = None
        self._leases: list[Lease] = []
        self._next = 0
        self._journal_path = journal_path
        if journal_path:
            self._journal = Wal(journal_path, fsync=True)
        else:
            self._journal = None

    # -- plumbing -------------------------------------------------------
    def _call(self, fn: Callable, *args, alloc: bool = False, **kwargs):
        if not self.online:
            raise LinkDown(f"node {self.node_id} is offline")
        self.stats.total_rpc += 1
        self.stats.total_wait += self.latency
        if alloc:
            self.stats.alloc_rpc += 1
            self.stats.alloc_wait += self.latency
        return fn(*args, **kwargs)

    def _txn_id(self) -> str:
        self._seq += 1
        return f"{self.node_id}-{self._seq}"

    def _acquire_lease(self) -> None:
        self._release_lease(self._lease)
        info = self._call(
            self.server.grant, self.node_id, self.lease_size, alloc=True
        )
        self._lease = Lease(
            lease_id=info["lease_id"],
            node_id=self.node_id,
            lo=int(info["lo"]),
            hi=int(info["hi"]),
            epoch=int(info["epoch"]),
            expires_at=float(info["expires_at"]),
        )
        self._leases.append(self._lease)
        self._next = self._lease.lo

    def _release_lease(self, lease: Optional[Lease], cursor: Optional[int] = None) -> None:
        """Hand the unused tail of a lease back to the coordinator."""
        if lease is None or not self.online:
            return
        if cursor is None:
            cursor = lease.cursor
        try:
            self._call(self.server.release, lease.lease_id, lease.epoch, cursor)
            lease.status = "released"
        except (LinkDown, FencedError):
            pass

    def _range_claim(self, txn_id: str) -> int:
        lease = self._lease
        if lease is not None and self.server.clock.now() >= lease.expires_at:
            # The coordinator may have fenced this range already.  Do not
            # spend any remaining numbers from it: they might be reissued.
            self._release_lease(lease, cursor=self._next - 1)
            self._lease = None
            lease = None
        if lease is None or self._next > lease.hi:
            if lease is not None:
                # Transparently return the never-touched tail and reserve a
                # fresh range.  Keeps expiry-driven churn hole-free.
                self._release_lease(lease, cursor=self._next - 1)
            self._acquire_lease()
            lease = self._lease
        number = self._next
        self._next += 1
        self._durable_claim(txn_id, number, lease)
        return number

    def _durable_claim(self, txn_id: str, number: int, lease: Lease) -> None:
        if self._journal is not None:
            self._journal.append(
                "claim",
                txn_id=txn_id,
                number=number,
                lease_id=lease.lease_id,
                epoch=lease.epoch,
            )
            self.stats.local_durable_writes += 1

    # -- business API ---------------------------------------------------
    def begin(self, payload: str) -> Txn:
        txn_id = self._txn_id()
        if self.mode == "range":
            return self._begin_range(txn_id, payload)
        return self._begin_sync(txn_id, payload)

    def _begin_range(self, txn_id: str, payload: str) -> Txn:
        number = self._range_claim(txn_id)
        assert self._lease is not None
        return Txn(
            txn_id=txn_id,
            node_id=self.node_id,
            number=number,
            lease_id=self._lease.lease_id,
            epoch=self._lease.epoch,
            payload=payload,
            mode="range",
        )

    def _begin_sync(self, txn_id: str, payload: str) -> Txn:
        info = self._call(
            self.server.claim_sync, txn_id, self.node_id, payload, alloc=True
        )
        return Txn(
            txn_id=txn_id,
            node_id=self.node_id,
            number=int(info["number"]),
            lease_id=None,
            epoch=None,
            payload=payload,
            mode="sync",
        )

    def _require_open(self, txn: Txn) -> None:
        if txn.state != "open":
            raise TxnRejected(f"transaction {txn.txn_id} is {txn.state}")

    def commit(self, txn: Txn) -> None:
        self._require_open(txn)
        self._call(
            self.server.commit_txn,
            txn.txn_id,
            txn.number,
            txn.node_id,
            txn.payload,
            txn.lease_id,
            txn.epoch,
        )
        txn.state = "committed"

    def cancel(self, txn: Txn) -> None:
        self._require_open(txn)
        self._call(
            self.server.cancel_txn,
            txn.txn_id,
            txn.number,
            txn.node_id,
            txn.lease_id,
            txn.epoch,
        )
        txn.state = "cancelled"

    def expose(self, txn: Txn, receipt_id: Optional[str] = None) -> None:
        """Show the number externally; it can never be granted again."""
        if txn.state != "committed":
            raise TxnRejected("only committed numbers may be exposed")
        self._call(self.server.expose, txn.number, txn.txn_id)
        txn.state = "exposed"
        if receipt_id is not None:
            txn.receipt_id = receipt_id

    def publish(self, txn: Txn, receipt_id: Optional[str] = None) -> bool:
        rid = receipt_id or txn.receipt_id
        if rid is None:
            raise TxnRejected("no receipt id for publication")
        return self._call(
            self.server.publish, rid, txn.number, txn.txn_id
        )

    def close(self, release: bool = True) -> None:
        if release:
            self._release_lease(self._lease, cursor=self._next - 1)
        if self._journal is not None:
            self._journal.close()
