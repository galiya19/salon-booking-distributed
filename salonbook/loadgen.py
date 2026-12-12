import random
import time
from collections import Counter

from .metrics import latency_summary
from .cluster import Envelope
from .types import (
    Book, Customer, Procedure, DAY_MIN, OPEN_MIN, CLOSE_MIN, SLOT_MIN,
)

PROCEDURES = list(Procedure)


def generate_requests(num_salons, num_requests, seed=1, days=30,
                      hot_prob=0.3, retry_prob=0.05):
    """Seeded, so a failing run can be replayed exactly.

    - Salon popularity is skewed: weight 1/(i+1), so a few salons get most traffic.
    - With probability hot_prob a request goes for a 'prime time' slot
      (14:00 on a Saturday), which creates heavy contention.
    - With probability retry_prob an earlier request is re-sent unchanged
      (same request_id), like an impatient client.
    """
    rng = random.Random(seed)
    salon_ids = list(range(num_salons))
    weights = [1 / (i + 1) for i in salon_ids]
    saturdays = [d for d in range(days) if d % 7 == 5] or [0]
    slots_per_day = (CLOSE_MIN - OPEN_MIN) // SLOT_MIN

    requests = []
    for n in range(num_requests):
        if requests and rng.random() < retry_prob:
            requests.append(rng.choice(requests))  # exact duplicate
            continue
        salon = rng.choices(salon_ids, weights=weights)[0]
        proc = rng.choice(PROCEDURES)
        if rng.random() < hot_prob:
            day, minute = rng.choice(saturdays), 14 * 60
        else:
            day = rng.randrange(days)
            minute = OPEN_MIN + rng.randrange(slots_per_day) * SLOT_MIN
        customer = Customer(f"c{n}", f"+7700{n:07d}", f"c{n}@example.com")
        requests.append(
            Envelope(salon, Book(f"r{n}", proc, day * DAY_MIN + minute, customer))
        )
    return requests


def count_double_bookings(cluster):
    """Correctness invariant. Must always be 0."""
    bad = 0
    for state in cluster.salons.values():
        by_proc = {}
        for b in state.confirmed_bookings():
            by_proc.setdefault(b.procedure, []).append(b)
        for bookings in by_proc.values():
            bookings.sort(key=lambda b: b.start)
            for a, b in zip(bookings, bookings[1:]):
                if b.start < a.end:
                    bad += 1
    return bad


def run_load(cluster, requests):
    """Send every request, collect metrics."""
    first_result = {}          # request_id -> first Result seen
    retry_mismatches = 0       # a retry must get the same answer
    outcomes = Counter()
    per_salon = Counter()
    per_group = Counter()

    t0 = time.perf_counter()
    for env in requests:
        result = cluster.apply(env)
        rid = env.command.request_id
        if rid in first_result:
            if result != first_result[rid]:
                retry_mismatches += 1
        else:
            first_result[rid] = result
        outcomes["accepted" if result.ok else f"rejected:{result.reason}"] += 1
        per_salon[env.salon_id] += 1
        per_group[cluster.router.group_for(env.salon_id)] += 1
    elapsed = time.perf_counter() - t0

    return {
        "requests": len(requests),
        "seconds": elapsed,
        "throughput": len(requests) / elapsed if elapsed else float("inf"),
        "outcomes": dict(outcomes),
        "top_salons": per_salon.most_common(5),
        "per_group": dict(sorted(per_group.items())),
        "double_bookings": count_double_bookings(cluster),
        "retry_mismatches": retry_mismatches,
    }


def run_distributed_load(sim, groups, client, requests, spacing=5):
    """Schedule bookings and measure how many unique requests receive a reply."""
    per_salon = Counter()
    per_group = Counter()
    request_ids = set()
    simulation_start = sim.now
    wall_clock_start = time.perf_counter()

    for index, request in enumerate(requests):
        per_salon[request.salon_id] += 1
        per_group[client.router.group_for(request.salon_id)] += 1
        request_ids.add(request.request_id)
        sim.schedule(index * spacing, lambda request=request: client.submit(request))

    # Leave time after the last submission for retries and replica catch-up.
    submission_window = len(requests) * spacing
    retry_window = client.timeout * client.max_attempts
    sim.run(simulation_start + submission_window + retry_window + 500)
    elapsed = time.perf_counter() - wall_clock_start
    simulated_seconds = (sim.now - simulation_start) / 1000
    completed = 0
    outcomes = Counter()
    for request_id in request_ids:
        if request_id in client.results:
            completed += 1
            result = client.results[request_id]
            outcome = "accepted" if result.ok else f"rejected:{result.reason}"
        elif request_id in client.pending:
            outcome = "pending"
        else:
            outcome = "in_doubt"
        outcomes[outcome] += 1

    latency = latency_summary(client, request_ids, sim.now - simulation_start)
    return {
        **latency,
        "latency_p50_ms": latency["p50_ms"],
        "latency_p95_ms": latency["p95_ms"],
        "requests": len(requests),
        "unique_requests": len(request_ids),
        "duplicate_requests": len(requests) - len(request_ids),
        "completed": completed,
        "completion_rate": completed / len(request_ids) if request_ids else 0,
        "execution_seconds": elapsed,
        "simulation_ms": sim.now - simulation_start,
        "execution_throughput": completed / elapsed if elapsed else 0,
        "simulated_throughput": (
        completed / simulated_seconds if simulated_seconds else 0
        ),
        "outcomes": dict(outcomes),
        "top_salons": per_salon.most_common(5),
        "per_group": dict(sorted(per_group.items())),
        "network_stats": dict(sim.stats),
        "total_sends": client.total_sends,
    }


def count_distributed_double_bookings(groups):
    """Count overlapping appointments across all replica copies."""

    overlaps = 0
    for replicas in groups.values():
        for replica in replicas:
            overlaps += count_double_bookings(replica.state)
    return overlaps


def replicas_match(first, other):
    if first.log != other.log:
        return False

    if first.commit_index != other.commit_index:
        return False

    if first.applied_seq != other.applied_seq:
        return False

    if first.state.seen != other.state.seen:
        return False

    if first.state.salons.keys() != other.state.salons.keys():
        return False

    for salon_id, salon in first.state.salons.items():
        other_salon = other.state.salons[salon_id]

        if salon.bookings != other_salon.bookings:
            return False

        if salon.seen != other_salon.seen:
            return False

        if salon.counter != other_salon.counter:
            return False

    return True


def check_group_consistency(groups):
    """Check whether replicas have converged within each group."""

    consistency = {}

    for group_id, replicas in groups.items():
        first = replicas[0]

        consistency[group_id] = all(
            replicas_match(first, replica)
            for replica in replicas[1:]
        )

    return consistency
