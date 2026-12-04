#!/usr/bin/env python3
"""Compare per-sync issuance with range reservation.

Runs the same business traffic through a per-transaction coordinator call
("sync") and through range leases ("range"), then reports:

    * coordinator allocation round trips and accumulated latency
    * holes: numbers consumed from the monotone space but neither registered
      nor returned to the free pool (cancelled claims, abandoned claims,
      fenced lease tails)

Two scenarios are exercised: an all-healthy run (every node releases cleanly)
and a failure run where a node disappears mid-stream.
"""
from __future__ import annotations

import argparse
import json
import tempfile
from pathlib import Path

from voucher_ledger import LedgerServer, Node, SimClock


def run(mode: str, txns: int, lease_size: int, fail: bool, latency: float = 0.001):
    tmp = tempfile.TemporaryDirectory()
    clock = SimClock()
    server = LedgerServer(f"{tmp.name}/db", f"{tmp.name}/wal", clock=clock, lease_ttl=30)
    nodes = [Node(f"N{i}", server, mode=mode, lease_size=lease_size, latency=latency)
             for i in range(3)]
    cancels = 0
    exposed_numbers = set()
    burnt_at_failure = 0
    for i in range(txns):
        node = nodes[i % len(nodes)]
        if fail and i == txns // 2:
            # The node dies while a transaction is still open: the claim is
            # made, never committed.  Its range lease (range mode) also stops
            # heartbeating.  Time then moves past the TTL.
            node.begin(f"payload-{i}-lost")
            before = server.state()["holes"]
            node.online = False
            clock.advance(31)
            server.fence_expired()
            server.fence_node(node.node_id)
            burnt_at_failure = server.state()["holes"] - before
            continue
        if not node.online:
            # Traffic routed away from the dead node afterwards.
            node = next(n for n in nodes if n.online)
        t = node.begin(f"payload-{i}")
        if i % 7 == 0:
            node.cancel(t)
            cancels += 1
        else:
            node.commit(t)
            # every 4th committed voucher is externally shown
            if i % 4 == 0:
                node.expose(t, receipt_id=f"R-{mode}-{i}")
                node.publish(t)
                exposed_numbers.add(t.number)
    for n in nodes:
        if n.online:
            n.close()
    state = server.state()
    totals = {
        "mode": mode,
        "transactions": txns,
        "cancels": cancels,
        "registered": state["registered"],
        "exposed": state["exposed"],
        "published": state["published"],
        "holes": state["holes"],
        "burnt_at_failure": burnt_at_failure,
        "high_water": state["high_water"],
        "free_returned": state["free_total"],
        "alloc_rpc": sum(n.stats.alloc_rpc for n in nodes),
        "total_rpc": sum(n.stats.total_rpc for n in nodes),
        "alloc_wait_s": round(sum(n.stats.alloc_wait for n in nodes), 6),
        "total_wait_s": round(sum(n.stats.total_wait for n in nodes), 6),
    }
    server.close()
    tmp.cleanup()
    return totals


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--txns", type=int, default=300)
    ap.add_argument("--lease-size", type=int, default=32)
    ap.add_argument("--latency", type=float, default=0.001)
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args()

    healthy = [run(m, args.txns, args.lease_size, False, args.latency)
               for m in ("sync", "range")]
    failing = [run(m, args.txns, args.lease_size, True, args.latency)
               for m in ("sync", "range")]

    if args.json:
        print(json.dumps({"healthy": healthy, "failure": failing}, indent=2))
        return

    cols = ("mode", "registered", "holes", "burnt_at_failure", "exposed",
            "published", "alloc_rpc", "total_rpc", "alloc_wait_s",
            "total_wait_s")
    for title, rows in (("healthy run", healthy), ("one node lost", failing)):
        print(f"\n{title}  ({args.txns} transactions, lease={args.lease_size}, "
              f"latency={args.latency * 1000:.1f} ms)")
        print("  " + "".join(f"{c:>13}" for c in cols))
        for r in rows:
            print("  " + "".join(f"{str(r[c]):>13}" for c in cols))


if __name__ == "__main__":
    main()
