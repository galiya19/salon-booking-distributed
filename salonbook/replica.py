from dataclasses import dataclass

from .group_state import GroupState
from .messages import Redirect, Request, Response
from .salon_state import SalonState
from .sim import Node
from .types import Result


@dataclass(frozen=True)
class LogEntry:
    term: int
    command: object  # None is an empty command used after an election


@dataclass(frozen=True)
class RequestVote:
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int


@dataclass(frozen=True)
class VoteResponse:
    term: int
    vote_granted: bool


@dataclass(frozen=True)
class AppendEntries:
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: tuple
    leader_commit: int


@dataclass(frozen=True)
class AppendResponse:
    term: int
    success: bool
    prev_log_index: int
    match_index: int


class ReplicaNode(Node):
    """One replica of a salon calendar, using Raft."""

    def __init__(self, node_id, peers, salon_ids=None, service_ms=0, queue_limit=64):
        super().__init__(node_id)
        if service_ms < 0:
            raise ValueError("service_ms must be nonnegative")
        if queue_limit < 1:
            raise ValueError("queue_limit must be positive")
        self.queue_limit = queue_limit
        self.queued = set()
        self.service_ms = service_ms
        self.available_at = 0
        self.peers = peers

        if salon_ids is None:
            self.state = SalonState()
        else:
            self.state = GroupState(salon_ids)

        self.role = "follower"
        self.current_term = 0
        self.voted_for = None
        self.leader_id = None
        self.votes_received = set()

        # Index 0 is a placeholder so real entries start at index 1.
        self.log = [LogEntry(0, None)]
        self.commit_index = 0
        self.applied_seq = 0

        self.next_index = {}
        self.match_index = {}
        self.waiting_clients = {}

        self.heartbeat_interval = 10
        self.election_timeout = 0
        self.election_deadline = 0

    @property
    def is_leader(self):
        return self.role == "leader"

    def on_start(self):
        self._reset_election_timer()

    def _reset_election_timer(self):
        self.election_timeout = self.sim.rng.randint(50, 100)
        self.election_deadline = self.sim.now + self.election_timeout
        self.set_timer(self.election_timeout, self._election_timeout_expired)

    def _election_timeout_expired(self):
        if self.role == "leader":
            return
        if self.sim.now < self.election_deadline:
            return
        self._start_election()

    def _has_majority(self):
        total_nodes = len(self.peers) + 1
        majority = total_nodes // 2 + 1
        return len(self.votes_received) >= majority

    def _start_election(self):
        self.current_term += 1
        self.role = "candidate"
        self.leader_id = None
        self.voted_for = self.id
        self.votes_received = {self.id}
        self._reset_election_timer()
        if self._has_majority():
            self._become_leader()
            return
        vote = RequestVote(
            self.current_term, self.id, len(self.log) - 1, self.log[-1].term
        )
        for peer in self.peers:
            self.send(peer, vote)

    def _become_follower(self, term):
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
        self.role = "follower"
        self.leader_id = None
        self.waiting_clients.clear()
        self.queued.clear()

    def on_recover(self):
        self._become_follower(self.current_term)
        self._reset_election_timer()

    def _become_leader(self):
        self.available_at = self.sim.now
        self.role = "leader"
        self.leader_id = self.id

        self.next_index = {}
        self.match_index = {}

        for peer in self.peers:
            self.next_index[peer] = len(self.log)
            self.match_index[peer] = 0

        self.log.append(LogEntry(self.current_term, None))
        self._advance_commit()
        self._heartbeat(self.current_term)

    def _heartbeat(self, term):
        if not self.is_leader or term != self.current_term:
            return
        self._broadcast_log()
        self.set_timer(self.heartbeat_interval, lambda: self._heartbeat(term))

    def _broadcast_log(self):
        for peer in self.peers:
            self._send_log(peer)

    def _send_log(self, peer):
        start = self.next_index[peer]
        prev = start - 1
        self.send(peer, AppendEntries(
            self.current_term, self.id, prev, self.log[prev].term,
            tuple(self.log[start:]), self.commit_index,
        ))

    def on_message(self, src, msg):
        if isinstance(msg, Request):
            if self.is_leader:
                self._admit_request(src, msg.command)
            elif self.leader_id is not None:
                self.send(src, Redirect(msg.command.request_id, self.leader_id, msg.token))
            return

        if msg.term > self.current_term:
            self._become_follower(msg.term)
            self._reset_election_timer()

        if isinstance(msg, RequestVote):
            self._handle_vote_request(src, msg)
        elif isinstance(msg, AppendEntries):
            self._handle_append(src, msg)
        elif msg.term == self.current_term:
            if isinstance(msg, VoteResponse) and self.role == "candidate":
                if msg.vote_granted:
                    self.votes_received.add(src)
                    if self._has_majority():
                        self._become_leader()
            elif isinstance(msg, AppendResponse) and self.is_leader:
                self._handle_append_response(src, msg)

    def _handle_vote_request(self, src, msg):
        up_to_date = (msg.last_log_term, msg.last_log_index) >= (
            self.log[-1].term, len(self.log) - 1
        )
        granted = (
            msg.term == self.current_term
            and self.voted_for in (None, msg.candidate_id)
            and up_to_date
        )
        if granted:
            self.voted_for = msg.candidate_id
            self._reset_election_timer()
        self.send(src, VoteResponse(self.current_term, granted))

    def _handle_append(self, src, msg):
        prev = msg.prev_log_index
        if msg.term < self.current_term:
            self.send(src, AppendResponse(self.current_term, False, prev, 0))
            return

        self._become_follower(msg.term)
        self.leader_id = msg.leader_id
        self._reset_election_timer()
        if prev >= len(self.log) or self.log[prev].term != msg.prev_log_term:
            self.send(src, AppendResponse(self.current_term, False, prev, 0))
            return

        for offset, entry in enumerate(msg.entries):
            index = prev + 1 + offset
            if index == len(self.log) or self.log[index].term != entry.term:
                self.log[index:] = msg.entries[offset:]
                break

        matched = prev + len(msg.entries)
        self.commit_index = max(self.commit_index, min(msg.leader_commit, matched))
        self._apply_committed()
        self.send(src, AppendResponse(self.current_term, True, prev, matched))

    def _handle_append_response(self, src, msg):
        if msg.success:
            self.match_index[src] = max(self.match_index[src], msg.match_index)
            self.next_index[src] = self.match_index[src] + 1
            self._advance_commit()
        elif (msg.prev_log_index == self.next_index[src] - 1
              and msg.prev_log_index > self.match_index[src]):
            self.next_index[src] -= 1
            self._send_log(src)

    def _advance_commit(self):
        """Commit through a current-term entry once a majority has copied it."""
        replicated = sorted([len(self.log) - 1, *self.match_index.values()], reverse=True)
        majority_index = replicated[len(replicated) // 2]
        if majority_index > self.commit_index and self.log[majority_index].term == self.current_term:
            self.commit_index = majority_index
            self._apply_committed()

    def _apply_committed(self):
        """Apply committed commands in order and reply to waiting clients."""
        while self.applied_seq < self.commit_index:
            self.applied_seq += 1
            command = self.log[self.applied_seq].command
            if command is not None:
                result = self.state.apply(command)
                for client in self.waiting_clients.pop(self.applied_seq, ()):
                    self.send(client, Response(command.request_id, result))

    def _admit_request(self, src, command):
        """One FIFO worker per leader handles client messages. Raft timers run independently."""
        rid = command.request_id
        duplicate = self.state.duplicate_result(command)
        if duplicate is not None:  # an applied retry, or a reused ID with a different command
            self.send(src, Response(rid, duplicate))
            return
        if rid in self.queued:
            return
        for index in range(self.commit_index + 1, len(self.log)):
            pending = self.log[index].command
            if pending == command:  # same command, not just the same ID
                self.waiting_clients.setdefault(index, set()).add(src)
                return
        outstanding = len(self.queued) + len(self.log) - 1 - self.commit_index
        if outstanding >= self.queue_limit:
            self.send(src, Response(rid, Result(False, reason="busy")))
            return
        if self.service_ms == 0:
            self._handle_request(src, command)
            return
        self.queued.add(rid)
        term = self.current_term
        self.available_at = max(self.sim.now, self.available_at) + self.service_ms

        def finish():
            if self.is_leader and self.current_term == term:
                self.queued.discard(rid)
                self._handle_request(src, command)

        self.set_timer(self.available_at - self.sim.now, finish)

    def _handle_request(self, src, command):
        self.waiting_clients[len(self.log)] = {src}
        self.log.append(LogEntry(self.current_term, command))
        self._advance_commit()
        self._broadcast_log()
