from salonbook.harness import build_multi_cluster
from salonbook.cluster import Envelope
from salonbook.types import Book, Customer, Procedure


def test_multiple_groups_created():

    sim, groups, client = build_multi_cluster(
        num_salons=10,
        num_groups=2,
        num_replicas=3
    )

    assert len(groups) == 2

    for group_id in groups:
        assert len(groups[group_id]) == 3

    assert len(sim.nodes) == 7


def test_salons_assigned_correctly():

    sim, groups, client = build_multi_cluster()

    for replica in groups[0]:
        assert set(replica.state.salons) == {0, 2, 4, 6, 8}

    for replica in groups[1]:
        assert set(replica.state.salons) == {1, 3, 5, 7, 9}


def test_each_group_elects_leader():

    sim, groups, client = build_multi_cluster()

    sim.run(500)

    for group_id in groups:
        leaders = []

        for replica in groups[group_id]:
            if replica.is_leader:
                leaders.append(replica)

        assert len(leaders) == 1


def test_bookings_in_different_salons():

    sim, groups, client = build_multi_cluster()

    sim.run(500)

    customer = Customer("Alice", "123", "alice@example.com")

    booking = Book(
        "req1", Procedure.MANICURE, 540, customer
    )

    client.submit(Envelope(0, booking))
    client.submit(Envelope(1, booking))

    sim.run(2000)

    assert client.results[(0, "req1")].ok
    assert client.results[(1, "req1")].ok

    # Check that all replicas have the booking
    for salon_id in [0, 1]:
        group_id = salon_id % 2

        for replica in groups[group_id]:
            salon = replica.state.salons[salon_id]
            assert len(salon.confirmed_bookings()) == 1


def test_conflict_inside_same_salon():

    sim, groups, client = build_multi_cluster()

    sim.run(500)

    customer = Customer("Alice", "123", "alice@example.com")

    first = Book(
        "req1", Procedure.MANICURE, 540, customer
    )

    second = Book(
        "req2", Procedure.MANICURE, 540, customer
    )

    client.submit(Envelope(0, first))

    sim.run(1000)

    client.submit(Envelope(0, second))

    sim.run(2000)

    assert client.results[(0, "req1")].ok
    assert not client.results[(0, "req2")].ok
    assert client.results[(0, "req2")].reason == "slot_taken"


def test_group_failure_does_not_block_other_group():
    sim, groups, client = build_multi_cluster()

    sim.run(500)

    # Crash two replicas in group 0
    failed = groups[0][:2]

    for replica in failed:
        replica.crash()

    survivor = groups[0][2]
    old_commit = survivor.commit_index

    customer = Customer(
        "Alice", "123", "alice@example.com"
    )

    command = Book(
        "req1", Procedure.MANICURE, 540, customer
    )

    # Submit one booking to each group
    client.submit(Envelope(0, command))
    client.submit(Envelope(1, command))

    sim.run(1000)

    # Group 0 cannot commit without a majority
    assert (0, "req1") not in client.results
    assert survivor.commit_index == old_commit

    # Group 1 continues working normally
    assert client.results[(1, "req1")].ok

    # Recover the crashed replicas
    for replica in failed:
        replica.recover()

    sim.run(2500)

    # Group 0 can now complete the booking
    assert client.results[(0, "req1")].ok

    # Verify convergence within both groups
    for group_id, replicas in groups.items():
        first = replicas[0]

        for replica in replicas:
            assert replica.log == first.log
            assert replica.commit_index == first.commit_index

            salon = replica.state.salons[group_id]

            assert len(salon.confirmed_bookings()) == 1