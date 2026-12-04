# voucher_ledger

A small write-ahead-logged transaction library that hands out voucher
("ticket") numbers, registers them in a business table, and stays correct
across crashes, lost nodes, and partial disaster-recovery restores.

## Guarantees

| Guarantee | Where |
|---|---|
| A committed number is registered at most once | `registrations.number UNIQUE` + `_apply_commit` replay guard |
| A number shown externally is never granted again | `vouchers.status='exposed'` is terminal; free-pool insertions exclude it |
| Cancelled numbers need not be reused | cancellation writes a `cancelled` tombstone and never recycles |
| No duplicate issuance after a lost node | lease fencing burns the unconfirmed tail; per-sync open claims are tombstoned |
| Duplicate publication receipts can't double-register | `publications.receipt_id` is a unique key; replay is a no-op |
| Torn/corrupt WAL tail is tolerated | per-line CRC + canonical-JSON check, suffix truncated |
| DR from an old snapshot replays forward correctly | `applied_seq` marks the SQLite high-water; WAL replay is idempotent |

## Layout

```
voucher_ledger/wal.py     -- CRC-protected append-only log
voucher_ledger/store.py   -- SQLite schema + primitive mutations
voucher_ledger/ledger.py  -- coordinator (LedgerServer), node, recovery
tests/test_ledger.py      -- 20 unittest cases
bench/compare_modes.py    -- sync issuance vs range reservation
```

Run:

```
python3 -m unittest discover -s tests -v
python3 -m bench.compare_modes --txns 300
```

## Design notes

**Write-ahead ordering.** Every coordinator mutation is a WAL record:
`append → fsync → apply to SQLite → set applied_seq` inside one SQLite
transaction. Recovery replays records with `seq > applied_seq`, so a crash
between any two steps is repaired without double-applying.

**Two number paths.**

*Per-sync* (`Node(mode="sync")`): one coordinator round trip per transaction.
A `txn.begin` WAL record claims the number and records a tombstone in
`vouchers` immediately, so a node that vanishes mid-transaction cannot cause
that number to be handed to anyone else.

*Range reservation* (`Node(mode="range")`): the coordinator grants
`[lo, hi]` with an epoch and TTL. The node claims locally and journals to
its own WAL, committing back to the coordinator. On range switch or clean
shutdown it **releases** the unspent tail into the free pool, so healthy
runs are nearly hole-free. If the node goes silent past the TTL, the
coordinator **fences** the lease and burns the tail above the last
coordinator-confirmed commit. The node's later commit attempts are rejected
with `FencedError`, and a fresh lease never overlaps a live cursor.

**Exposure.** `expose(number, txn)` writes a `number.expose` WAL record
before returning. Once applied, the number is terminal: `cancel_txn` and
`commit_txn` reject it, and the number is never inserted into `free_ranges`.
The partial-receipt DR path only moves `exposed → published`; it can't move
anything back.

**Receipts.** `publish(receipt_id, number)` lives only in SQLite (not the
WAL) on purpose. Restoring an old snapshot can therefore drop receipts that
were already applied; redelivery is absorbed by the receipt-id primary key,
and a receipt id arriving with a different payload raises
`ReceiptConflictError` instead of silently mutating.

## Measured behaviour (`--txns 300 --lease-size 32`, 1 ms simulated RTT)

```
healthy run         registered  holes  alloc_rpc  alloc_wait
sync                      257     43        300        0.300 s
range                     257     43         12        0.012 s

one node lost       registered  holes  burnt_at_failure
sync                      256     44               0
range                     256     85              43
```

What this shows:

- **Waiting.** Range reservation cuts allocation round trips from one per
  transaction to one per range (~25× here) and the allocation latency
  proportionally. Sync mode pays a coordinator RTT on every `begin`.
- **Holes.** In the healthy case both modes have the same holes (from the
  business's own cancellations). Losing a node changes both, differently:
  range mode burns the dead node's unconfirmed tail (43 numbers for a lease
  of 32 plus skew), the price of never issuing a number twice. Sync mode
  burns only the one claim that was open at the moment of death, because the
  coordinator knew every claim — but it paid 300 allocation RTTs to buy that
  knowledge.
