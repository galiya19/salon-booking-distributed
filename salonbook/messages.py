from dataclasses import dataclass

from .types import BookingLookup, Result


@dataclass(frozen=True)
class Request:
    """Client -> leader. `command` is a Book or Cancel."""
    command: object
    token: tuple | None = None


@dataclass(frozen=True)
class Response:
    """Leader -> client."""
    request_id: str | tuple
    result: Result | BookingLookup

@dataclass(frozen=True)
class Redirect:
    request_id: str | tuple
    leader_id: str
    token: tuple | None
