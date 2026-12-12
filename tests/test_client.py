from salonbook.sim import Simulation, Node
from salonbook.simclient import SimClient
from salonbook.messages import Response
from salonbook.types import Book, Customer, Procedure, Result


class SilentReplica(Node):
    def on_message(self, src, msg):
        pass


def setup_client(max_attempts=3):
    sim = Simulation(min_delay=1, max_delay=1)

    sim.add_node(SilentReplica("r0"))

    client = SimClient(
        "client", "r0",
        timeout=50,
        max_attempts=max_attempts
    )

    sim.add_node(client)

    command = Book(
        "req1",
        Procedure.MANICURE,
        540,
        Customer("Alice", "123", "alice@example.com")
    )

    return sim, client, command


def test_pending_duplicate_does_not_restart_retries():
    sim, client, command = setup_client()

    client.submit(command)

    sim.run(10)
    client.submit(command)

    assert client.attempts["req1"] == 1
    assert sim.stats["sent"] == 1

    sim.run(60)

    assert client.attempts["req1"] == 2
    assert sim.stats["sent"] == 2


def test_resubmission_clears_previous_failure():
    sim, client, command = setup_client(max_attempts=1)

    client.submit(command)
    sim.run(50)

    assert "req1" in client.failed
    assert "req1" not in client.pending

    client.submit(command)

    assert "req1" not in client.failed

    client.on_message(
        "r0", Response("req1", Result(True, "b1"))
    )

    assert client.results["req1"].ok
    assert "req1" not in client.failed


def test_old_retry_timer_does_not_affect_new_submission():
    sim, client, command = setup_client()

    client.submit(command)
    sim.run(10)

    client.on_message(
        "r0", Response("req1", Result(True, "b1"))
    )

    client.submit(command)

    sim.run(50)

    assert client.attempts["req1"] == 1
    assert sim.stats["sent"] == 2

    sim.run(60)

    assert client.attempts["req1"] == 2
    assert sim.stats["sent"] == 3

def test_late_definite_reply_clears_doubt_but_busy_does_not():
    sim, client, command = setup_client(max_attempts=1)
    client.submit(command)
    sim.run(55)
    client.on_message("r0", Response("req1", Result(False, reason="busy")))
    assert client.in_doubt == {"req1"}
    client.on_message("r0", Response("req1", Result(True, "b1")))
    assert not client.in_doubt and not client.failed
    assert client.acknowledged_bookings["req1"] == (command, Result(True, "b1"))
