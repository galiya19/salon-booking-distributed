import unittest

from salonbook.harness import build_cluster
from salonbook.messages import Request
from salonbook.types import Book, Cancel, Customer, Procedure
from salonbook.view import count_overlaps


def booking(rid, start=540):
    return Book(rid, Procedure.MANICURE, start,
                Customer(rid, "123", rid + "@example.com"))


def leader_of(replicas):
    leaders = [r for r in replicas if r.is_leader and not r.crashed]
    assert len(leaders) == 1, [(r.id, r.role, r.current_term) for r in replicas]
    return leaders[0]


def check_consistency(replicas):
    for r in replicas:
        assert 0 <= r.applied_seq == r.commit_index < len(r.log)
        assert count_overlaps(r.state) == 0
        for other in replicas:
            end = min(r.commit_index, other.commit_index) + 1
            assert r.log[:end] == other.log[:end]


def check_convergence(replicas):
    check_consistency(replicas)
    first = replicas[0]
    for r in replicas:
        assert r.log == first.log
        assert r.commit_index == first.commit_index == len(first.log) - 1
        assert r.state.snapshot() == first.state.snapshot()
        assert r.state.seen == first.state.seen
        assert r.state.bookings == first.state.bookings


class RaftTests(unittest.TestCase):
    def test_booking_cancel_and_retry(self):
        sim, replicas, client = build_cluster()
        sim.run(250)
        leader_of(replicas)
        a = booking("alice")
        client.submit(a)
        client.submit(booking("bob"))
        sim.run(600)
        self.assertEqual(len(client.results), 2)
        self.assertEqual(sum(r.ok for r in client.results.values()), 1)
        winner = next(r for r in client.results.values() if r.ok)
        client.submit(a)
        sim.run(800)
        self.assertEqual(len(leader_of(replicas).state.bookings), 1)
        client.submit(Cancel("cancel", winner.booking_id))
        sim.run(1100)
        self.assertTrue(client.results["cancel"].ok)
        client.submit(booking("replacement"))
        sim.run(1400)
        self.assertTrue(client.results["replacement"].ok)
        check_convergence(replicas)

    def test_leader_crash_and_recovery(self):
        sim, replicas, client = build_cluster()
        sim.run(250)
        old = leader_of(replicas)
        client.submit(booking("before"))
        sim.run(550)
        self.assertTrue(client.results["before"].ok)
        old.crash()
        client.submit(booking("conflict"))
        client.submit(booking("after", 660))
        sim.run(1050)
        new = leader_of(replicas)
        self.assertNotEqual(old.id, new.id)
        self.assertEqual(client.results["conflict"].reason, "slot_taken")
        self.assertTrue(client.results["after"].ok)
        old.recover()
        sim.run(1500)
        check_convergence(replicas)

    def test_minority_cannot_commit_and_log_is_repaired(self):
        sim, replicas, client = build_cluster(num_replicas=5)
        sim.run(300)
        old = leader_of(replicas)
        others = [r for r in replicas if r != old]
        sim.partition([old.id], [r.id for r in others])
        old_commit = old.commit_index
        # Send only to the isolated leader; no other replica sees this command.
        client.send(old.id, Request(booking("isolated")))
        sim.run(650)
        self.assertEqual(old.commit_index, old_commit)
        self.assertNotIn("isolated", old.state.seen)
        self.assertTrue(any(e.command is not None and e.command.request_id == "isolated"
                            for e in old.log))
        new = leader_of(others)
        self.assertNotEqual(old.id, new.id)
        client.submit(booking("majority"))
        sim.run(950)
        self.assertTrue(client.results["majority"].ok)
        self.assertNotIn("isolated", client.results)
        check_consistency(replicas)

        sim.heal()
        sim.run(1400)
        check_convergence(replicas)
        self.assertFalse(old.is_leader)
        self.assertNotIn("isolated", old.state.seen)
        self.assertFalse(any(e.command is not None and e.command.request_id == "isolated"
                             for e in old.log))


def test_election_safety():
    from unittest.mock import patch
    from salonbook.replica import ReplicaNode

    original = ReplicaNode._become_leader

    for seed in range(1, 11):
        elected = {}

        def record_election(replica):
            term = replica.current_term

            assert elected.get(term, replica.id) == replica.id

            elected[term] = replica.id
            original(replica)

        with patch.object(
            ReplicaNode, "_become_leader", record_election
        ):
            sim, replicas, client = build_cluster(
                seed=seed, num_replicas=5
            )

            sim.run(300)

            old = leader_of(replicas)
            others = [r for r in replicas if r != old]

            sim.partition(
                [old.id], [r.id for r in others]
            )

            sim.run(700)

            new = leader_of(others)

            assert new.current_term > old.current_term

            sim.heal()
            sim.run(1200)

            leader_of(replicas)

            assert len(elected) >= 2

            check_convergence(replicas)


def test_duplicate_after_leader_change():
    sim, replicas, client = build_cluster()

    sim.run(250)

    old = leader_of(replicas)

    command = booking("retry")

    client.submit(command)
    sim.run(550)

    result = client.results.pop("retry")
    assert result.ok

    old.crash()
    sim.run(850)

    assert leader_of(replicas).id != old.id

    client.submit(command)
    sim.run(1200)

    assert client.results["retry"] == result

    old.recover()
    sim.run(1600)

    check_convergence(replicas)

    for replica in replicas:
        assert len(replica.state.bookings) == 1