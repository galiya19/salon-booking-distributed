from pprint import pprint

from salonbook.metrics import acknowledged_bookings_survive
from salonbook.harness import build_multi_cluster
from salonbook.loadgen import (
    generate_requests,
    run_distributed_load,
    count_distributed_double_bookings,
    check_group_consistency,
)


NUM_SALONS = 5_000
NUM_GROUPS = 5
NUM_REPLICAS = 5
NUM_REQUESTS = 10_000
DROP_PROB = 0.3
SEED = 1


def main():
    sim, groups, client = build_multi_cluster(
        num_salons=NUM_SALONS,
        num_groups=NUM_GROUPS,
        num_replicas=NUM_REPLICAS,
        drop_prob=DROP_PROB,
        seed=SEED,
    )

    # Give each group time to elect a leader before the first booking arrives.
    sim.run(500)

    requests = generate_requests(
        num_salons=NUM_SALONS,
        num_requests=NUM_REQUESTS,
        seed=SEED,
    )

    metrics = run_distributed_load(sim, groups, client, requests)
    metrics["double_bookings"] = count_distributed_double_bookings(groups)
    metrics["acknowledged_bookings_survive"] = acknowledged_bookings_survive(groups, client)
    metrics["group_consistency"] = check_group_consistency(groups)

    print("\nDISTRIBUTED BOOKING SYSTEM")
    print("--------------------------")
    print(f"Salons: {NUM_SALONS}")
    print(f"Groups: {NUM_GROUPS}")
    print(f"Replicas per group: {NUM_REPLICAS}")
    print(f"Message loss: {DROP_PROB * 100}%")

    print("\nSimulation results:")
    pprint(metrics)


if __name__ == "__main__":
    main()
