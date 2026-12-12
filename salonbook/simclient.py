from .cluster import Envelope
from .messages import Redirect, Request, Response
from .sim import Node
from .types import Book, BookingLookup, QueryBooking, Result, valid_request_id


class SimClient(Node):
    """Sends requests and retries until it receives a response."""

    def __init__(self, node_id, leader_id, timeout=50,
                 max_attempts=40, replica_ids=None,
                 router=None, group_replica_ids=None,
                 num_salons=None):

        super().__init__(node_id)

        self.leader_id = leader_id
        self.replica_ids = tuple(replica_ids or [leader_id])
        self.timeout = timeout
        self.max_attempts = max_attempts

        self.pending = {}
        self.attempts = {}
        self.results = {}
        self.in_doubt = set()
        self.failed = set()  # Attempts that exhausted their retry budget.
        self.uncertain_commands = {}
        self.started_at = {}
        self.replied_at = {}
        self.acknowledged_bookings = {}
        self.last_route = {}
        self.query_number = 0
        self.retry_generation = {}
        self.send_count = 0

        # Multi-group routing
        self.router = router
        self.group_replica_ids = group_replica_ids
        self.num_salons = num_salons
        self.group_leaders = {}

        if group_replica_ids is not None:
            for group_id in group_replica_ids:
                self.group_leaders[group_id] = (
                    group_replica_ids[group_id][0]
                )

    def query_booking(self, request_id, salon_id=None):
        """Submit a fresh Raft lookup by original booking request ID. Return its result key."""
        self.query_number += 1
        query = QueryBooking((self.id, "query", self.query_number), request_id)
        if self.router is not None:
            if salon_id is None:
                raise ValueError("A multi-group lookup needs a salon_id")
            query = Envelope(salon_id, query)
        self.submit(query)
        return query.request_id

    def submit(self, command):
        rid = command.request_id

        # Ignore requests that are already pending
        if rid in self.pending:
            return

        self.failed.discard(rid)
        self.started_at.setdefault(rid, self.sim.now)

        # Check that the salon exists
        if self.router is not None:
            if command.salon_id < 0 or command.salon_id >= self.num_salons:
                self.replied_at.setdefault(rid, self.sim.now)
                self.results[rid] = Result(
                    ok=False, reason="unknown_salon"
                )
                return

        self.pending[rid] = command
        self.attempts[rid] = 0

        self.retry_generation[rid] = (
            self.retry_generation.get(rid, 0) + 1
        )

        self._try_send(rid, self.retry_generation[rid])

    def _try_send(self, rid, generation, redirect=None):

        if rid not in self.pending:
            return

        if generation != self.retry_generation[rid]:
            return

        if self.attempts[rid] >= self.max_attempts:
            if rid not in self.results:
                self.in_doubt.add(rid)
                self.failed.add(rid)
                self.uncertain_commands[rid] = self.pending[rid]
            del self.pending[rid]
            return

        command = self.pending[rid]

        # Find the right replica group
        if self.router is not None:
            group_id = self.router.group_for(command.salon_id)
            replicas = self.group_replica_ids[group_id]
            leader = self.group_leaders[group_id]
        else:
            replicas = self.replica_ids
            leader = self.leader_id

        # Try another replica if the leader does not respond
        previous_hint, previous_target = self.last_route.get(rid, (None, None))
        if self.attempts[rid] == 0 or leader != previous_hint:
            target = leader
        else:
            target = replicas[(replicas.index(previous_target) + 1) % len(replicas)]
        if redirect is None:
            self.last_route[rid] = (leader, target)
        else:
            target = redirect

        self.attempts[rid] += 1
        self.send_count += 1

        self.send(target, Request(command, (generation, self.attempts[rid])))
        self.set_timer(
            self.retry_delay(self.attempts[rid]),
            lambda: self._try_send(rid, generation)
        )

    def retry_delay(self, attempt):
        if attempt == 1:
            return self.timeout
        ceiling = self.timeout * 2 ** min(attempt - 2, 2)
        return self.sim.rng.randint(ceiling // 2, ceiling)

    def on_message(self, src, msg):

        if isinstance(msg, Redirect):
            rid = msg.request_id
            if rid not in self.pending or msg.token != (self.retry_generation[rid], self.attempts[rid]):
                return
            if self.router is None:
                self.leader_id = msg.leader_id
            else:
                group = self.router.group_for(self.pending[rid].salon_id)
                self.group_leaders[group] = msg.leader_id
            # Keep the last replica probed so a stale hint cannot stop round-robin discovery.
            self.last_route[rid] = (msg.leader_id, src)
            if self.attempts[rid] < self.max_attempts:
                self.retry_generation[rid] += 1
                self._try_send(rid, self.retry_generation[rid], redirect=msg.leader_id)
            return

        if isinstance(msg, Response):
            rid = msg.request_id

            command = self.pending.get(rid, self.uncertain_commands.get(rid))
            if command is None:
                return

            # Remember the leader of this group
            if self.router is not None:
                group_id = self.router.group_for(command.salon_id)
                self.group_leaders[group_id] = src
            else:
                self.leader_id = src

            if isinstance(msg.result, Result) and msg.result.reason == "busy":
                return  # The scheduled retry already includes backoff.

            self.replied_at.setdefault(rid, self.sim.now)
            self.results[rid] = msg.result
            self.in_doubt.discard(rid)
            self.failed.discard(rid)
            self.uncertain_commands.pop(rid, None)
            operation = command.command if isinstance(command, Envelope) else command
            if isinstance(operation, Book) and isinstance(msg.result, Result) and msg.result.ok:
                self.acknowledged_bookings[rid] = (operation, msg.result)
            if (isinstance(msg.result, BookingLookup) and isinstance(operation, QueryBooking)
                    and valid_request_id(operation.original_request_id)):
                original = operation.original_request_id
                if isinstance(command, Envelope):
                    original = (command.salon_id, original)
                if msg.result.booking is not None:
                    self.acknowledged_bookings[original] = (msg.result.booking, msg.result.original_result)
                if original in self.in_doubt:
                    if msg.result.status == "unknown":
                        self.submit(self.uncertain_commands[original])
                    else:
                        self.results[original] = msg.result.original_result
                        self.replied_at.setdefault(original, self.sim.now)
                        self.in_doubt.remove(original)
                        self.failed.discard(original)
                        self.uncertain_commands.pop(original)

            self.pending.pop(rid, None)

    @property
    def total_sends(self):
        return self.send_count