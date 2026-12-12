"""Completion, latency and message overhead under increasing message loss.

Same setup as distributed_load.py: 5,000 salons, 5 groups x 5 replicas, 10,000 requests,
service_ms=0 (no capacity limit), client timeout 50 ms, 40 attempts. After the load phase the
loss is turned off, every in-doubt request is looked up with query_booking, and the safety
checks run. Times are simulated milliseconds except wall_s.
"""
import csv
import time
from collections import Counter
from pathlib import Path

from salonbook.harness import build_multi_cluster
from salonbook.loadgen import (
    check_group_consistency, count_distributed_double_bookings, generate_requests, run_distributed_load,
)
from salonbook.metrics import acknowledged_bookings_survive

LOSS = (0.0, 0.1, 0.3, 0.5, 0.6, 0.7)
SEEDS = (1, 2, 3)
SALONS, GROUPS, REPLICAS, REQUESTS = 5000, 5, 5, 10_000
HEAL_MS = 30_000


def finish_pending(sim, client):
    while client.pending:
        sim.run(sim.now + 100)


def reconcile(sim, client):
    """Look up every in-doubt request at once. The client resubmits the ones that come back unknown."""
    lookups = [client.query_booking(request_id, salon_id) for salon_id, request_id in sorted(client.in_doubt)]
    finish_pending(sim, client)
    unknown = sum(client.results[key].status == "unknown" for key in lookups)
    return len(lookups), unknown


def committed_duplicates(groups):
    """Extra copies of one request ID in a committed log (the state machine applies only the first)."""
    extra = 0
    for replicas in groups.values():
        first = replicas[0]
        ids = Counter(e.command.request_id for e in first.log[1:first.commit_index + 1] if e.command is not None)
        extra += sum(count - 1 for count in ids.values())
    return extra


def measure(loss, seed, requests):
    sim, groups, client = build_multi_cluster(SALONS, GROUPS, REPLICAS, seed=seed, drop_prob=loss)
    sim.run(500)
    started = time.perf_counter()
    m = run_distributed_load(sim, groups, client, requests)
    row = dict(
        loss=loss, seed=seed, unique_requests=m["unique_requests"], completed=m["completed"],
        completion_rate=round(m["completion_rate"], 4), in_doubt=m["outcomes"].get("in_doubt", 0),
        still_pending=m["outcomes"].get("pending", 0), p50_ms=m["p50_ms"], p95_ms=m["p95_ms"],
        client_sends=m["total_sends"], sends_per_request=round(m["total_sends"] / m["unique_requests"], 2),
        network_messages=m["network_stats"]["sent"], load_phase_ms=m["simulation_ms"],
        identical_at_end_of_load=all(check_group_consistency(groups).values()),
    )
    sim.drop_prob = 0
    sim.run(sim.now + HEAL_MS)
    finish_pending(sim, client)
    looked_up, unknown = reconcile(sim, client)
    sim.run(sim.now + 500)
    row.update(
        looked_up=looked_up, unknown_then_resubmitted=unknown, left_in_doubt=len(client.in_doubt),
        double_bookings=count_distributed_double_bookings(groups),
        acks_on_every_replica=acknowledged_bookings_survive(groups, client, recovered=True),
        identical_after_heal=all(check_group_consistency(groups).values()),
        committed_duplicates=committed_duplicates(groups), wall_s=round(time.perf_counter() - started, 2),
    )
    return row


def main():
    requests = generate_requests(SALONS, REQUESTS, seed=1)
    rows = []
    print("loss seed completed/unique  in_doubt p50  p95  sends/req  looked_up unknown->resubmitted "
          "left  dbl acks identical(end/healed)")
    for loss in LOSS:
        for seed in SEEDS:
            r = measure(loss, seed, requests)
            rows.append(r)
            print(f"{loss:.1f}  {seed}   {r['completed']}/{r['unique_requests']} ({r['completion_rate']:.1%})"
                  f"  {r['in_doubt']:5}  {r['p50_ms']}  {r['p95_ms']}  {r['sends_per_request']:5}"
                  f"  {r['looked_up']:5}  {r['unknown_then_resubmitted']:5}  {r['left_in_doubt']}"
                  f"  {r['double_bookings']}  {r['acks_on_every_replica']}"
                  f"  {r['identical_at_end_of_load']}/{r['identical_after_heal']}")
    Path("artifacts").mkdir(exist_ok=True)
    with open("artifacts/loss-sweep.csv", "w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()
