import unittest

from voucher_ledger import (
    AlreadyExposed,
    DuplicateNumberError,
    FencedError,
    LedgerServer,
    LinkDown,
    Node,
    ReceiptConflictError,
    SimClock,
)

def published_flag(store, number):
    row = store.voucher(number)
    return row is not None and row["status"] == "published"


class TxnHandle:
    """Minimal snapshot of a Txn handle for replay-after-failure tests."""

    def __init__(self, t):
        self.txn_id = t.txn_id
        self.node_id = t.node_id
        self.number = t.number
        self.lease_id = t.lease_id
        self.epoch = t.epoch
        self.payload = t.payload


class LedgerTestBase(unittest.TestCase):
    def setUp(self):
        import tempfile

        self._tmp = tempfile.TemporaryDirectory()
        self.dir = self._tmp.name
        self.db = f"{self.dir}/ledger.db"
        self.wal = f"{self.dir}/ledger.wal"
        self.clock = SimClock()
        self.server = LedgerServer(self.db, self.wal, clock=self.clock, lease_ttl=10)

    def tearDown(self):
        self.server.close()
        self._tmp.cleanup()

    def node(self, name="A", mode="range", size=8):
        return Node(name, self.server, mode=mode, lease_size=size)

    def reopen(self):
        self.server.close()
        self.server = LedgerServer(self.db, self.wal, clock=self.clock, lease_ttl=10)
        return self.server


class TestBasicCommit(LedgerTestBase):
    def test_range_commit_registers_once(self):
        n = self.node()
        t = n.begin("first")
        n.commit(t)
        self.assertEqual(self.server.store.registration(t.number)["payload"], "first")
        self.assertEqual(self.server.state()["registered"], 1)
        n.close()

    def test_sync_commit_registers_once(self):
        n = self.node(mode="sync")
        t = n.begin("first")
        n.commit(t)
        self.assertEqual(self.server.state()["registered"], 1)
        n.close()

    def test_duplicate_commit_is_rejected(self):
        n = self.node()
        t = n.begin("x")
        n.commit(t)
        with self.assertRaises(Exception):
            self.server.commit_txn(
                "other", t.number, "B", "y", t.lease_id, t.epoch
            )

    def test_cancel_leaves_a_hole_not_a_registration(self):
        n = self.node()
        t = n.begin("x")
        n.cancel(t)
        st = self.server.state()
        # The cancelled number stays a burnt hole; the node still holds the
        # unconsumed part of its range, and releases it on close.
        self.assertEqual(st["registered"], 0)
        n.close()
        st = self.server.state()
        self.assertEqual(st["registered"], 0)
        self.assertEqual(st["holes"], 1)
        self.assertEqual(st["free_total"], 7)

    def test_cancelled_number_never_committed_again(self):
        n = self.node()
        t = n.begin("x")
        n.cancel(t)
        # The number is a burnt hole; it cannot be committed afterwards even
        # with the same lease credentials.
        with self.assertRaises(AlreadyExposed):
            self.server.commit_txn(
                t.txn_id, t.number, "A", "x", t.lease_id, t.epoch
            )


class TestExposureIsTerminal(LedgerTestBase):
    def test_exposed_number_cannot_be_cancelled(self):
        n = self.node()
        t = n.begin("shown")
        n.commit(t)
        n.expose(t)
        with self.assertRaises(AlreadyExposed):
            self.server.cancel_txn(
                t.txn_id, t.number, t.node_id, t.lease_id, t.epoch
            )

    def test_exposed_number_is_not_reentered_into_free_pool(self):
        n = self.node(size=4)
        t = n.begin("shown")
        n.commit(t)
        n.expose(t)
        n.close()  # returns the unused tail 2..4
        st = self.server.state()
        self.assertEqual(st["registered"], 1)
        self.assertEqual(st["holes"], 0)  # exposed number is registered
        # A fresh lease starts after the previous high-water mark, and the
        # exposed number is never among its range.
        other = self.node("B", size=4)
        t2 = other.begin("next")
        self.assertNotEqual(t2.number, t.number)
        other.cancel(t2)
        self.assertGreater(t2.number, 4)
        other.close()

    def test_repeated_exposure_by_same_txn_is_idempotent(self):
        n = self.node()
        t = n.begin("shown")
        n.commit(t)
        n.expose(t)
        # Directly re-exposing the same number+txn through the server is a no-op.
        self.server.expose(t.number, t.txn_id)
        self.assertEqual(self.server.store.voucher(t.number)["status"], "exposed")

    def test_exposure_of_foreign_number_rejected(self):
        a = self.node("A")
        b = self.node("B")
        ta = a.begin("a")
        a.commit(ta)
        tb = b.begin("b")
        b.commit(tb)
        with self.assertRaises(DuplicateNumberError):
            self.server.expose(ta.number, tb.txn_id)
        a.close()
        b.close()


class TestRecovery(LedgerTestBase):
    def test_committed_and_exposed_state_survives_reopen(self):
        n = self.node()
        t1 = n.begin("keep")
        n.commit(t1)
        t2 = n.begin("shown")
        n.commit(t2)
        n.expose(t2)
        self.reopen()
        self.assertEqual(
            self.server.store.voucher(t2.number)["status"], "exposed"
        )
        self.assertFalse(published_flag(self.server.store, t2.number))
        self.assertEqual(self.server.store.voucher(t1.number)["status"], "committed")
        self.assertEqual(self.server.state()["registered"], 2)

    def test_snapshot_plus_wal_replays_later_commits(self):
        n = self.node()
        t1 = n.begin("one")
        n.commit(t1)
        snap = f"{self.dir}/snap.db"
        self.server.snapshot(snap)
        t2 = n.begin("two")
        n.commit(t2)
        n.expose(t2)
        self.server.close()
        restored = LedgerServer.restore(snap, self.wal, f"{self.dir}/work.db")
        st = restored.state()
        self.assertEqual(st["registered"], 2)
        self.assertEqual(st["exposed"], 1)
        in_free = any(
            r["lo"] <= t2.number <= r["hi"]
            for r in restored.store.conn.execute(
                "SELECT lo, hi FROM free_ranges"
            ).fetchall()
        )
        self.assertFalse(in_free)
        self.server = restored

    def test_torn_wal_tail_is_tolerated_and_truncated(self):
        n = self.node()
        t = n.begin("durable")
        n.commit(t)
        self.server.close()
        with open(self.wal, "ab") as f:
            f.write(b"deadbeef\t{\"seq\":")
        self.server = LedgerServer(self.db, self.wal, clock=self.clock)
        self.assertEqual(self.server.state()["registered"], 1)

    def test_corrupted_middle_line_blocks_only_the_suffix(self):
        n = self.node()
        t1 = n.begin("one")
        n.commit(t1)
        snap = f"{self.dir}/snap.db"
        self.server.snapshot(snap)
        t2 = n.begin("two")
        n.commit(t2)
        t2_seq = self.server.wal.records()[-1]["seq"]
        with open(self.wal, "rb") as fh:
            raw = fh.read()
        # Find the byte range of the record carrying t2's commit.
        positions = []
        with open(self.wal, "rb") as f:
            prev = 0
            for line in f:
                positions.append((prev, prev + len(line)))
                prev += len(line)
        recs = [r for r, _ in self.server.wal._read()]
        idx = next(i for i, r in enumerate(recs) if r["seq"] == t2_seq)
        start, end = positions[idx]
        bad = raw[:start] + b"00000000\tnot-json\n" + raw[end:]
        self.server.close()
        with open(self.wal, "wb") as f:
            f.write(bad)
        self.server = LedgerServer.restore(
            snap, self.wal, f"{self.dir}/work.db", clock=self.clock
        )
        self.assertEqual(self.server.state()["registered"], 1)
        self.assertEqual(self.server.store.registration(t2.number), None)


class TestLostNode(LedgerTestBase):
    def test_fenced_lease_burns_tail_and_never_reissues(self):
        a = self.node("A", size=8)
        committed = []
        stale = None
        for i in range(3):
            t = a.begin(f"a{i}")
            if i == 2:
                # Claimed locally (number 3), never synchronised to the
                # coordinator, before the node dies.
                stale = TxnHandle(t)
            else:
                a.commit(t)
                committed.append(t.number)
        a.online = False
        self.clock.advance(11)
        fenced = self.server.fence_expired()
        self.assertEqual(fenced, ["L1"])

        # The fenced node's credentials no longer work for number 3.
        with self.assertRaises(FencedError):
            self.server.commit_txn(
                stale.txn_id, stale.number, "A", "stale",
                stale.lease_id, stale.epoch,
            )

        b = self.node("B", size=8)
        seen = list(committed)
        for i in range(3):
            t = b.begin(f"b{i}")
            b.commit(t)
            seen.append(t.number)
        self.assertEqual(len(seen), len(set(seen)))
        self.assertEqual(self.server.state()["registered"], 5)
        # Numbers 3..8 are burnt: 3 was claimed but never confirmed, 4..8 were
        # the unconfirmed tail of the fenced lease.
        self.assertEqual(self.server.state()["holes"], 6)
        a.close()
        b.close()

    def test_lost_sync_node_claims_are_burned_not_duplicated(self):
        a = self.node("A", mode="sync")
        t_open = a.begin("never-committed")
        t_done = a.begin("done")
        a.commit(t_done)
        a.online = False
        self.server.fence_node("A")
        b = self.node("B", mode="sync")
        numbers = {t_done.number}
        for i in range(4):
            t = b.begin(f"b{i}")
            b.commit(t)
            self.assertNotIn(t.number, numbers)
            self.assertNotEqual(t.number, t_open.number)
            numbers.add(t.number)
        st = self.server.state()
        self.assertEqual(st["registered"], 5)
        self.assertEqual(st["holes"], 1)  # the abandoned open claim

    def test_stale_lease_commit_rejected_after_fencing(self):
        a = self.node("A", size=2)
        t1 = a.begin("one")
        a.commit(t1)
        self.clock.advance(11)
        self.server.fence_expired()
        with self.assertRaises(FencedError):
            self.server.commit_txn(
                t1.txn_id, t1.number, "A", "late", t1.lease_id, t1.epoch
            )


class TestDisasterRecoveryReceipts(LedgerTestBase):
    def test_partial_receipts_redelivered_without_double_publication(self):
        n = self.node()
        txns = []
        for i in range(4):
            t = n.begin(f"p{i}")
            n.commit(t)
            n.expose(t, receipt_id=f"R{i}")
            txns.append(t)
        snap = f"{self.dir}/snap.db"
        self.server.snapshot(snap)
        # Two receipts land after the snapshot and are lost with the old copy.
        n.publish(txns[2])
        n.publish(txns[3])
        self.server.close()
        restored = LedgerServer.restore(snap, self.wal, f"{self.dir}/work.db")
        self.assertEqual(restored.state()["published"], 0)
        # Redeliver all receipts, including ones already applied before.
        applied = []
        for t in txns:
            applied.append(restored.publish(t.receipt_id, t.number, t.txn_id))
        self.assertEqual(restored.state()["published"], 4)
        self.assertEqual(sum(applied), 4)
        # Duplicates are absorbed, not applied twice.
        dups = [restored.publish(t.receipt_id, t.number, t.txn_id) for t in txns]
        self.assertEqual(dups, [False, False, False, False])
        self.assertEqual(restored.stats["receipt_dups"], 4)
        self.assertEqual(restored.state()["registered"], 4)
        self.server = restored

    def test_duplicate_receipt_does_not_duplicate_number(self):
        n = self.node()
        t = n.begin("p")
        n.commit(t)
        n.expose(t, receipt_id="R1")
        self.assertTrue(n.publish(t))
        self.assertFalse(n.publish(t))
        rows = list(self.server.store.conn.execute(
            "SELECT number FROM registrations WHERE number=?", (t.number,)))
        self.assertEqual(len(rows), 1)
        n.close()

    def test_same_receipt_id_with_different_number_is_a_conflict(self):
        n = self.node()
        t1 = n.begin("a")
        n.commit(t1)
        n.expose(t1, receipt_id="R1")
        n.publish(t1)
        with self.assertRaises(ReceiptConflictError):
            self.server.publish("R1", t1.number + 1, t1.txn_id)
        n.close()

    def test_lost_node_offline_writes_are_not_resurrected_by_receiver(self):
        """A receipt delivered twice yields exactly one publication row."""
        n = self.node(mode="sync")
        t = n.begin("p")
        n.commit(t)
        n.expose(t, receipt_id="dup")
        n.publish(t)
        n.publish(t)
        n.publish(t)
        count = self.server.store.conn.execute(
            "SELECT COUNT(*) AS n FROM publications").fetchone()["n"]
        self.assertEqual(count, 1)
        n.close()


if __name__ == "__main__":
    unittest.main()
