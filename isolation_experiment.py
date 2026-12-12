"""Failure isolation: does a failure in one replica group slow down the others?

5,000 salons, 5 groups x 3 replicas, service_ms=2, one booking request every 4 ms from 500 ms
to 6,500 ms. From 1,000 to 3,000 ms group 0 either loses two of its three replicas (crash) or
has every link between its replicas cut (partition). For requests submitted during that window
we count, per group, how many were answered within 500 ms. Afterwards every in-doubt request
is reconciled with query_booking and the safety checks run.
"""
import csv
from pathlib import Path
from statistics import median

from loss_experiment import finish_pending, reconcile
from salonbook.harness import build_multi_cluster
from salonbook.loadgen import check_group_consistency, count_distributed_double_bookings, generate_requests
from salonbook.metrics import acknowledged_bookings_survive

GROUPS, FAULT_START, FAULT_END, DEADLINE_MS = 5, 1000, 3000, 500


def measure(mode, seed=4):
    sim, groups, client = build_multi_cluster(5000, GROUPS, 3, seed=seed, service_ms=2)
    client.max_attempts = 8
    sim.run(500)
    for index, request in enumerate(generate_requests(5000, 1500, seed=seed, retry_prob=0)):
        sim.schedule(index * 4, lambda request=request: client.submit(request))
    group0 = groups[0]
    if mode == "crash majority of group 0":
        sim.schedule(FAULT_START - 500, lambda: [r.crash() for r in group0[:2]])
        sim.schedule(FAULT_END - 500, lambda: [r.recover() for r in group0[:2]])
    elif mode == "partition group 0":
        def split():
            for i, replica in enumerate(group0):
                sim.partition([replica.id], [other.id for other in group0[i + 1:]])
        sim.schedule(FAULT_START - 500, split)
        sim.schedule(FAULT_END - 500, sim.heal)
    sim.run(20_000)
    finish_pending(sim, client)
    rows = []
    for group in range(GROUPS):  # latency of direct replies, measured before any lookups
        keys = [k for k, t in client.started_at.items()
                if FAULT_START <= t < FAULT_END and k[0] % GROUPS == group]
        delays = [client.replied_at[k] - client.started_at[k] for k in keys if k in client.replied_at]
        rows.append(dict(
            mode=mode, group=group, submitted_during_fault=len(keys), answered_directly=len(delays),
            answered_within_500ms=sum(d <= DEADLINE_MS for d in delays), p50_ms=median(delays) if delays else None,
        ))
    in_doubt = len(client.in_doubt)
    looked_up, unknown = reconcile(sim, client)
    sim.run(sim.now + 500)
    for row in rows:
        row.update(
            in_doubt_before_reconcile=in_doubt, unknown_then_resubmitted=unknown, left_in_doubt=len(client.in_doubt),
            double_bookings=count_distributed_double_bookings(groups),
            identical=all(check_group_consistency(groups).values()),
            acks_on_every_replica=acknowledged_bookings_survive(groups, client, recovered=True),
        )
    return rows


def main():
    rows = []
    for mode in ("baseline", "crash majority of group 0", "partition group 0"):
        mine = measure(mode)
        rows += mine
        cells = "  ".join(f"g{r['group']} {r['answered_within_500ms']}/{r['submitted_during_fault']} p50={r['p50_ms']}"
                          for r in mine)
        last = mine[-1]
        print(f"{mode:27} {cells}")
        print(f"{'':27} in doubt {last['in_doubt_before_reconcile']} -> left {last['left_in_doubt']} after lookup;"
              f" double bookings {last['double_bookings']}; identical {last['identical']};"
              f" acks on every replica {last['acks_on_every_replica']}")
    Path("artifacts").mkdir(exist_ok=True)
    with open("artifacts/isolation.csv", "w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()
