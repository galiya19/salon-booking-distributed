"""Retry storms: the same overload workload with different client retry settings.

One Raft group (3 replicas), service_ms=5 (about 200 admitted requests per simulated second),
2,400 booking requests offered at 800 per second for 3 s, observed for 12 s. Only the client's
retry settings change between rows. "fixed" replaces the backoff with a constant delay equal to
the timeout, set from this script; the project code is unchanged.
"""
import csv
from pathlib import Path
from statistics import median

from salonbook.harness import build_multi_cluster
from salonbook.loadgen import count_distributed_double_bookings, generate_requests
from salonbook.metrics import latency_summary

SEEDS = (1, 2, 3)
SALONS, RATE, REQUESTS, OBSERVE_MS, SERVICE_MS = 5000, 800, 2400, 12_000, 5
CONFIGS = (  # name, timeout ms, backoff, max_attempts, leader queue_limit
    ("timeout 400 + backoff", 400, True, 40, 64),
    ("timeout 200 + backoff (default)", 200, True, 40, 64),
    ("timeout 100 + backoff", 100, True, 40, 64),
    ("timeout 50 + backoff", 50, True, 40, 64),
    ("timeout 200 fixed", 200, False, 40, 64),
    ("timeout 50 fixed", 50, False, 40, 64),
    ("timeout 200 + backoff, 8 attempts", 200, True, 8, 64),
    ("timeout 200 + backoff, no queue limit", 200, True, 40, 10**9),
)


def measure(seed, name, timeout, backoff, max_attempts, queue_limit, requests):
    sim, groups, client = build_multi_cluster(SALONS, 1, seed=seed, timeout=timeout, service_ms=SERVICE_MS)
    for replica in groups[0]:
        replica.queue_limit = queue_limit
    client.max_attempts = max_attempts
    if not backoff:
        client.retry_delay = lambda attempt: client.timeout
    sim.run(500)
    client.group_leaders[0] = next(r.id for r in groups[0] if r.is_leader)
    for index, request in enumerate(requests):
        sim.schedule(index * 1000 // RATE, lambda request=request: client.submit(request))
    sim.run(sim.now + OBSERVE_MS)
    replies = len(client.results)
    confirmed = sum(result.ok for result in client.results.values())
    latency = latency_summary(client, client.started_at, OBSERVE_MS)
    return dict(
        config=name, timeout_ms=timeout, backoff=backoff, max_attempts=max_attempts, queue_limit=queue_limit,
        seed=seed, submitted=len(requests), replies=replies, completion_rate=round(replies / len(requests), 4),
        confirmed=confirmed, throughput_rps=round(replies * 1000 / OBSERVE_MS, 1),
        goodput_rps=round(confirmed * 1000 / OBSERVE_MS, 1), client_sends=client.total_sends,
        sends_per_request=round(client.total_sends / len(requests), 1), in_doubt=len(client.in_doubt),
        pending=len(client.pending), p50_ms=latency["p50_ms"], p95_ms=latency["p95_ms"],
        p95_including_unanswered_ms=latency["p95_including_unanswered_ms"],
        double_bookings=count_distributed_double_bookings(groups),
    )


def main():
    rows = []
    for seed in SEEDS:
        requests = generate_requests(SALONS, REQUESTS, seed, retry_prob=0)
        for config in CONFIGS:
            rows.append(measure(seed, *config, requests))
    Path("artifacts").mkdir(exist_ok=True)
    with open("artifacts/retry-configs.csv", "w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)
    fields = ("replies", "completion_rate", "confirmed", "throughput_rps", "goodput_rps", "client_sends",
              "sends_per_request", "in_doubt", "p50_ms", "p95_including_unanswered_ms", "double_bookings")
    print(f"{'median of seeds ' + str(SEEDS):38}" + "".join(f"{f[:12]:>13}" for f in fields))
    for name, *_ in CONFIGS:
        mine = [r for r in rows if r["config"] == name]
        print(f"{name:38}" + "".join(f"{median(r[f] for r in mine):>13}" for f in fields))


if __name__ == "__main__":
    main()
