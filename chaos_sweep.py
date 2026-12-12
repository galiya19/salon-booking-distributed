"""Run the random chaos scenario from chaos_demo.py for many seeds and record each outcome.

A seed passes when, after healing and reconciling every in-doubt request with query_booking,
all replicas agree, every acknowledged booking is on every replica, there are no overlaps and
nothing is left in doubt. These are the same checks as tests/test_booking_recovery.py.
"""
import csv
import re
import time
from pathlib import Path

from chaos_demo import frames

SWEEPS = ((40, 1000, range(50)), (5000, 2000, range(30)))  # salons, fault window (ms), seeds


def run(salons, duration, seed):
    started = time.perf_counter()
    row = dict(salons=salons, fault_window_ms=duration, seed=seed, passed=False, acknowledged=None,
               reconciled_confirmed=None, reconciled_rejected=None, unknown_then_resubmitted=None,
               final_sim_ms=None, error="")
    try:
        last = list(frames(seed, chaos="random", duration=duration, num_salons=salons))[-1]
        confirmed, rejected, unknown = re.search(
            r"Reconciled: (\d+) confirmed, (\d+) rejected, (\d+) unknown", last).groups()
        row.update(
            passed="all acknowledgments survived; zero overlaps" in last and "In doubt   0" in last,
            acknowledged=int(re.search(r"Acknowledged bookings\s+(\d+)", last).group(1)),
            reconciled_confirmed=int(confirmed), reconciled_rejected=int(rejected),
            unknown_then_resubmitted=int(unknown),
            final_sim_ms=int(re.search(r"(\d+) ms simulated", last).group(1)),
        )
    except (AssertionError, RuntimeError) as error:  # raised by frames() when a safety check fails
        row["error"] = f"{type(error).__name__}: {error}"
    row["wall_s"] = round(time.perf_counter() - started, 2)
    return row


def main():
    rows = []
    for salons, duration, seeds in SWEEPS:
        mine = [run(salons, duration, seed) for seed in seeds]
        rows += mine
        passed = [r for r in mine if r["passed"]]
        total = lambda field: sum(r[field] for r in passed)
        print(f"{salons} salons, {duration} ms faults, seeds {seeds.start}-{seeds.stop - 1}: "
              f"passed {len(passed)}/{len(mine)}; in-doubt reconciled {total('reconciled_confirmed') + total('reconciled_rejected')}"
              f" -> {total('reconciled_confirmed')} confirmed, {total('reconciled_rejected')} rejected"
              f" ({total('unknown_then_resubmitted')} were unknown and resubmitted)")
        for r in mine:
            if not r["passed"]:
                print("  FAILED", r)
    Path("artifacts").mkdir(exist_ok=True)
    with open("artifacts/chaos-sweep.csv", "w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()
