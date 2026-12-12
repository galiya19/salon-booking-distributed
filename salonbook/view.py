"""Print replica states and check booking overlaps."""

from .group_state import GroupState


def salon_states(state):
    if isinstance(state, GroupState):
        return state.salons.items()
    return [(None, state)]


def replicas_identical(replicas):
    snaps = [r.state.snapshot() for r in replicas]
    return all(s == snaps[0] for s in snaps)


def count_overlaps(state):
    bad = 0
    for _, salon in salon_states(state):
        by_proc = {}
        for b in salon.confirmed_bookings():
            by_proc.setdefault(b.procedure, []).append(b)
        for bookings in by_proc.values():
            bookings.sort(key=lambda b: b.start)
            bad += sum(1 for a, b in zip(bookings, bookings[1:])
                       if b.start < a.end)
    return bad


def print_cluster(sim, replicas, title=""):
    print(f"\n=== t={sim.now}  {title} ===")
    for r in replicas:
        status = "CRASHED" if r.crashed else "up"
        n = sum(len(salon.confirmed_bookings())
                for _, salon in salon_states(r.state))
        print(f"  {r.id} [{r.role}] {status} term={r.current_term} "
              f"commit={r.commit_index} applied={r.applied_seq} "
              f"bookings={n} overlaps={count_overlaps(r.state)}")
    print(f"  booking snapshots identical: {'YES' if replicas_identical(replicas) else 'NO'}")


def print_groups(sim, groups, title=""):
    for group_id, replicas in groups.items():
        print_cluster(sim, replicas, f"{title} | Group {group_id}")


def print_bookings(replica, limit=10):
    """Show the first few bookings of one replica."""
    bookings = []
    for salon_id, salon in salon_states(replica.state):
        for booking in salon.confirmed_bookings():
            bookings.append((salon_id, booking))

    print(f"\n{replica.id}'s calendar (first {limit}):")
    for salon_id, b in sorted(bookings, key=lambda row: row[1].start)[:limit]:
        day, minute = divmod(b.start, 1440)
        prefix = f"salon {salon_id}  " if salon_id is not None else ""
        print(f"  {prefix}day {day:<2} {minute // 60:02d}:{minute % 60:02d}  "
              f"{b.procedure.value:<10} {b.customer.name}")
