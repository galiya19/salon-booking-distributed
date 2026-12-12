from salonbook.cluster import Envelope
from salonbook.harness import build_multi_cluster
from salonbook.messages import Request, Response
from salonbook.metrics import acknowledged_bookings_survive
from salonbook.types import Book, Cancel, Customer, Procedure


def setup_group(service_ms=0):
    sim, groups, client = build_multi_cluster(num_groups=1, service_ms=service_ms)
    sim.run(300)
    leader = next(r for r in groups[0] if r.is_leader)
    client.group_leaders[0] = leader.id
    booking = Book("first", Procedure.WAX, 600, Customer("Sam", "123", "s@example.com"))
    return sim, groups, client, leader, booking


def test_query_resolves_commit_after_all_write_replies_lost(monkeypatch):
    sim, groups, client, leader, booking = setup_group()
    send = sim.send

    def lose_write_reply(src, dst, message):
        if isinstance(message, Response) and message.request_id == (0, "first"):
            return
        send(src, dst, message)

    monkeypatch.setattr(sim, "send", lose_write_reply)
    client.max_attempts = 2
    client.submit(Envelope(0, booking))
    sim.run(500)
    assert (0, "first") in client.in_doubt
    assert (0, "first") not in client.results
    leader.crash()
    sim.run(800)
    client.max_attempts = 10
    key = client.query_booking("first", salon_id=0)
    sim.run(1200)
    assert client.results[key].status == "confirmed"
    assert client.results[(0, "first")].booking_id == "b1"
    assert not client.in_doubt
    client.submit(Envelope(0, Cancel("cancel", "b1")))
    sim.run(1500)
    cancelled = client.query_booking("first", salon_id=0)
    other_salon = client.query_booking("first", salon_id=1)
    sim.run(1800)
    assert client.results[cancelled].status == "cancelled"
    assert client.results[other_salon].status == "unknown"


def test_minority_cannot_serve_a_fresh_query_and_ack_survives_repair():
    sim, groups, client, leader, booking = setup_group()
    client.submit(Envelope(0, booking))
    sim.run(500)
    for replica in groups[0]:
        if replica != leader:
            replica.crash()
    client.max_attempts = 2
    lookup = client.query_booking("first", 0)
    sim.run(750)
    assert lookup in client.in_doubt
    assert lookup not in client.results
    for replica in groups[0]:
        if replica.crashed:
            replica.recover()
    sim.run(1200)
    assert acknowledged_bookings_survive(groups, client, recovered=True)
    del groups[0][1].state.salons[0].bookings["b1"]
    assert not acknowledged_bookings_survive(groups, client, recovered=True)


def test_leader_service_is_serial_and_queued_work_expires_on_crash():
    sim, groups, client, leader, booking = setup_group(service_ms=30)
    for index in range(3):
        command = Book(str(index), booking.procedure, booking.start, booking.customer)
        leader.on_message(client.id, Request(Envelope(0, command)))
    initial = len(leader.log)
    sim.run(329)
    assert len(leader.log) == initial
    sim.run(330)
    assert len(leader.log) == initial + 1
    leader.crash()
    sim.run(650)
    leader.recover()
    sim.run(950)
    assert all((0, "1") not in r.state.seen and (0, "2") not in r.state.seen for r in groups[0])


def test_unknown_lookup_resends_original_without_clearing_doubt():
    sim, groups, client, leader, booking = setup_group()
    command = Envelope(0, booking)
    client.max_attempts = 1
    sim.drop_prob = 1
    client.submit(command)
    sim.run(380)
    assert command.request_id in client.in_doubt
    sim.drop_prob = 0
    lookup = client.query_booking(booking.request_id, 0)
    while lookup not in client.results:
        sim.run(sim.now + 1)
    assert client.results[lookup].status == "unknown"
    assert command.request_id in client.pending and command.request_id in client.in_doubt
    sim.run(650)
    assert client.results[command.request_id].ok
    assert not client.in_doubt
    assert len(leader.state.salons[0].bookings) == 1


def test_script_reconciles_every_booking():
    from chaos_demo import frames
    last = list(frames(7))[-1]
    assert "Reconciled:" in last and "unknown->resubmitted" in last
    assert "In doubt   0" in last


def test_malformed_commands_are_total_on_replay():
    from salonbook.replica import LogEntry
    from salonbook.types import QueryBooking
    sim, groups, client, leader, booking = setup_group()
    commands = [
        object(), Envelope(0, object()), Envelope([], booking),
        Envelope(0, Cancel([], "b1")), Envelope(0, Cancel("bad", [])),
        Envelope(0, Book("invalid", [], [], booking.customer)),
        Envelope(0, booking), Envelope(0, QueryBooking(("q", 1), "first")),
        Envelope(0, QueryBooking(("q", 2), ("q", 1))),
        Envelope(0, QueryBooking(("q", 3), [])),
    ]
    for replica in groups[0]:
        assert replica.state.salons[0].apply(object()).reason == "invalid_command"
        assert replica.state.apply(commands[1]).reason == "invalid_command"
        assert replica.state.apply(commands[2]).reason == "invalid_request"
        replica.log.extend(LogEntry(leader.current_term, command) for command in commands)
        replica.commit_index = len(replica.log) - 1
        replica._apply_committed()
        assert replica.state.seen[(0, ("q", 2))].status == "unknown"
        assert replica.state.seen[(0, ("q", 3))].status == "unknown"
    from salonbook.loadgen import check_group_consistency
    assert check_group_consistency(groups) == {0: True}


def test_admission_coalesces_duplicates_and_busy_requests_retry():
    sim, groups, client, leader, booking = setup_group(service_ms=30)
    leader.queue_limit = 1
    first = Envelope(0, booking)
    second = Envelope(1, booking)
    client.submit(first)
    sim.run(312)
    finish_at = leader.available_at
    leader.on_message(client.id, Request(first))
    assert leader.available_at == finish_at
    client.submit(second)
    sim.run(335)
    assert second.request_id in client.pending and second.request_id not in client.results
    leader.on_message(client.id, Request(first))
    assert leader.available_at == finish_at
    sim.run(1500)
    assert client.results[first.request_id].ok and client.results[second.request_id].ok
    assert len(leader.state.salons[0].bookings) == 1


def test_retry_delay_is_seeded_and_bounded():
    def delays():
        _, _, client, _, _ = setup_group()
        return [client.retry_delay(i) for i in range(1, 14)]
    values = delays()
    assert values == delays()
    assert values[0] == 50 and 25 <= values[1] <= 50
    assert all(100 <= value <= 200 for value in values[3:])
    assert len(set(values[3:])) > 1


def test_lookup_acknowledgment_and_latency_include_original():
    from salonbook.metrics import latency_summary
    sim, groups, client, leader, booking = setup_group()
    command = Envelope(0, booking)
    # This client first learns about a booking through its query response.
    leader.on_message(client.id, Request(command))
    sim.run(400)
    assert not client.acknowledged_bookings
    lookup = client.query_booking("first", 0)
    sim.run(500)
    assert client.acknowledged_bookings[command.request_id][0] == booking
    assert acknowledged_bookings_survive(groups, client, recovered=True)
    sim.drop_prob = 1
    client.max_attempts = 1
    missing = Envelope(1, booking)
    client.submit(missing)
    sim.run(700)
    summary = latency_summary(client, [lookup, missing.request_id], duration=400)
    assert summary["in_doubt"] == summary["unanswered"] == 1
    assert summary["p95_ms"] < summary["p95_including_unanswered_ms"] == 400


def test_follower_redirects_before_timeout():
    sim, groups, client, leader, booking = setup_group()
    client.timeout = 1000
    client.group_leaders[0] = next(r.id for r in groups[0] if r != leader)
    command = Envelope(0, booking)
    client.submit(command)
    sim.run(450)
    assert client.results[command.request_id].ok
    assert client.group_leaders[0] == leader.id
    assert client.attempts[command.request_id] == 2


def test_redirects_reduce_sends_with_five_replicas_and_loss():
    from salonbook.loadgen import generate_requests, run_distributed_load
    sim, groups, client = build_multi_cluster(500, 3, 5, drop_prob=0.3)
    sim.run(500)
    requests = generate_requests(500, 1000, 1, retry_prob=0)
    run_distributed_load(sim, groups, client, requests)
    # Same seed, input and observation window measured before redirects.
    assert client.total_sends < 6285
    assert len(client.results) >= 988


def test_random_chaos_recovers_for_ten_seeds():
    from chaos_demo import frames
    for seed in range(10):
        replay = list(frames(seed, chaos="random", duration=1000, num_salons=40))
        assert "40 salons" in replay[0]
        assert "all acknowledgments survived; zero overlaps" in replay[-1]
        assert "In doubt   0" in replay[-1]
        if seed == 0:
            assert replay == list(frames(seed, "random", 1000, 40))


def test_scripted_crash_handles_absent_leader():
    from chaos_demo import schedule_chaos
    sim, groups, _ = build_multi_cluster(num_groups=2)
    for replicas in groups.values():
        for r in replicas:
            r.crash()
    events = schedule_chaos(sim, groups, 7)
    sim.run(450)
    assert "no live leader" in events[-1]


def test_immediate_local_rejection_counts_as_an_answer():
    from salonbook.metrics import latency_summary
    sim, _, client, _, booking = setup_group()
    command = Envelope(1000, booking)
    client.submit(command)
    stats = latency_summary(client, [command.request_id], 100)
    assert stats["unanswered"] == 0 and stats["p95_ms"] == 0


def test_in_doubt_cancel_resolves_without_resubmitting(monkeypatch):
    sim, groups, client, leader, booking = setup_group()
    client.submit(Envelope(0, booking))
    sim.run(400)
    booking_id = client.results[(0, "first")].booking_id
    send = sim.send

    def lose_cancel_reply(src, dst, message):
        if isinstance(message, Response) and message.request_id == (0, "cancel"):
            return
        send(src, dst, message)

    monkeypatch.setattr(sim, "send", lose_cancel_reply)
    client.max_attempts = 2
    client.submit(Envelope(0, Cancel("cancel", booking_id)))
    sim.run(700)
    assert (0, "cancel") in client.in_doubt
    lookup = client.query_booking("cancel", 0)
    sim.run(900)
    assert client.results[lookup].status == "cancelled"
    assert client.results[(0, "cancel")].ok
    assert not client.in_doubt and (0, "cancel") not in client.pending


def test_two_clients_reusing_a_request_id_cannot_share_a_confirmation():
    from salonbook.simclient import SimClient
    sim, groups, first_client, leader, booking = setup_group()
    second_client = SimClient("client2", leader.id, router=first_client.router,
                              group_replica_ids=first_client.group_replica_ids,
                              num_salons=first_client.num_salons)
    sim.add_node(second_client)
    second_client.group_leaders[0] = leader.id
    other = Book("first", Procedure.HAIRCUT, 720, Customer("Dana", "456", "d@example.com"))
    first_client.submit(Envelope(0, booking))
    sim.run(350)
    second_client.submit(Envelope(0, other))
    sim.run(600)
    assert first_client.results[(0, "first")].ok
    assert second_client.results[(0, "first")].reason == "request_id_conflict"
    assert (0, "first") not in second_client.acknowledged_bookings
    for replica in groups[0]:
        assert len(replica.state.salons[0].bookings) == 1


def test_unknown_lookup_is_not_a_promise_that_the_request_never_commits(monkeypatch):
    # "unknown" describes the log at the lookup's position. A delayed copy of the
    # original can still commit afterwards; dedup keeps its effect to one booking.
    from salonbook.types import QueryBooking
    sim, groups, client, leader, booking = setup_group()
    command = Envelope(0, booking)
    send = sim.send

    def delay_original(src, dst, message):
        if isinstance(message, Request) and message.command == command:
            sim.schedule(300, lambda: sim._deliver(src, dst, message))
            return
        send(src, dst, message)

    monkeypatch.setattr(sim, "send", delay_original)
    client.max_attempts = 1
    client.submit(command)
    sim.run(360)
    assert command.request_id in client.in_doubt
    # Ask the leader directly. The client ignores this reply (it did not issue the probe),
    # so it does not resubmit the original the way client.query_booking would.
    probe = Envelope(0, QueryBooking(("probe", 1), "first"))
    leader.on_message(client.id, Request(probe))
    sim.run(400)
    assert leader.state.seen[probe.request_id].status == "unknown"
    sim.run(800)  # the delayed original copy arrives and commits after the lookup
    assert client.results[command.request_id].ok
    assert not client.in_doubt
    for replica in groups[0]:
        assert len(replica.state.salons[0].bookings) == 1
