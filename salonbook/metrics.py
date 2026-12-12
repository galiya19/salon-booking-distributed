"""Observations use simulated milliseconds and the replies actually received by the client."""
from math import ceil

from .types import Book, DURATION_MIN


def percentile(values, fraction):
    if not values:
        return None
    ordered = sorted(values)
    return ordered[ceil(len(ordered) * fraction) - 1]


def latency_summary(client, request_ids, duration):
    """One observation per unique request, including pending and timed-out work."""
    keys = set(request_ids)
    delays = [client.replied_at[k] - client.started_at[k] for k in keys if k in client.replied_at]
    unanswered = len(keys) - len(delays)
    return {
        "p50_ms": percentile(delays, 0.50),
        "p95_ms": percentile(delays, 0.95),
        "p95_including_unanswered_ms": percentile(delays + [duration] * unanswered, 0.95),
        "in_doubt": len(keys & client.in_doubt),
        "unanswered": unanswered,
    }


def acknowledged_bookings_survive(groups, client, *, recovered=False):
    """Check acknowledged commands on a quorum and check every copy that applied them.

    After recovery, require the booking and its original result on every replica.
    Cancellation may change the booking's status without erasing its identity.
    """
    for group_id, replicas in groups.items():
        indexes = []
        for replica in replicas:
            entries = {}
            for index, entry in enumerate(replica.log):
                envelope = entry.command
                if envelope is not None and isinstance(envelope.command, Book):
                    entries.setdefault(envelope.request_id, index)
            indexes.append(entries)

        for key, (command, result) in client.acknowledged_bookings.items():
            salon_id, request_id = key
            if client.router.group_for(salon_id) != group_id:
                continue
            copies = 0
            applied = 0
            for replica, entries in zip(replicas, indexes):
                index = entries.get(key)
                if index is None or replica.log[index].command.command != command:
                    continue
                copies += 1
                if replica.applied_seq < index:
                    continue
                salon = replica.state.salons[salon_id]
                booking = salon.bookings.get(result.booking_id)
                if (salon.seen.get(request_id) != result or booking is None
                        or booking.procedure != command.procedure or booking.customer != command.customer
                        or booking.start != command.start
                        or booking.end != command.start + DURATION_MIN[command.procedure]):
                    return False
                applied += 1
            if copies <= len(replicas) // 2 or applied == 0 or (recovered and applied != len(replicas)):
                return False
    return True


class MetricsSampler:
    def __init__(self, sim, groups, client):
        self.sim = sim
        self.groups = groups
        self.client = client
        self.started_at = sim.now
        self.previous_time = sim.now
        self.previous_replies = set(client.replied_at)

    def sample(self):
        sim, client = self.sim, self.client
        replies = client.replied_at.keys() - self.previous_replies
        interval = sim.now - self.previous_time
        latency = latency_summary(client, client.started_at, sim.now - self.started_at)
        self.previous_time = sim.now
        self.previous_replies.update(replies)
        return {
            "time": sim.now,
            "rate": 1000 * len(replies) / interval if interval else 0,
            **latency,
            "p95": latency["p95_ms"],
            "pending": len(client.pending),
            "accepted": len(client.acknowledged_bookings),
            "sent": sim.stats["sent"],
            "dropped": sim.stats["dropped"],
            "crash_losses": sim.stats["lost_to_crash"],
            "groups": {
                group: [(r.id, "down" if r.crashed else r.role, r.current_term, r.commit_index)
                        for r in replicas]
                for group, replicas in self.groups.items()
            },
            "survive": acknowledged_bookings_survive(self.groups, client),
        }
