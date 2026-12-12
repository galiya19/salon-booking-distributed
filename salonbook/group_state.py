from .cluster import Envelope
from .salon_state import SalonState
from .types import Book, Cancel, QueryBooking, Result, valid_request_id


class GroupState:
    """Stores the salon calendars assigned to one replica group."""

    def __init__(self, salon_ids):
        self.salons = {salon_id: SalonState() for salon_id in salon_ids}
        self.seen = {}
        self.commands = {}  # (salon_id, request_id) -> the envelope that used this ID first

    def duplicate_result(self, envelope):
        """Return the stored result for a retry, a conflict if the ID was used
        for a different command, or None if the ID is new."""
        if envelope.request_id not in self.seen:
            return None
        if self.commands[envelope.request_id] != envelope:
            return Result(False, reason="request_id_conflict")
        return self.seen[envelope.request_id]

    def apply(self, envelope):
        if type(envelope) is not Envelope or type(envelope.command) not in (Book, Cancel, QueryBooking):
            return Result(False, reason="invalid_command")
        if type(envelope.salon_id) is not int or not valid_request_id(envelope.command.request_id):
            return Result(False, reason="invalid_request")
        duplicate = self.duplicate_result(envelope)
        if duplicate is not None:
            return duplicate

        salon = self.salons.get(envelope.salon_id)
        if salon is None:
            result = Result(ok=False, reason="unknown_salon")
        else:
            result = salon.apply(envelope.command)

        self.seen[envelope.request_id] = result
        self.commands[envelope.request_id] = envelope
        return result

    def snapshot(self):
        return tuple(
            (salon_id, self.salons[salon_id].snapshot())
            for salon_id in sorted(self.salons)
        )
