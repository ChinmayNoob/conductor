"""What can go wrong. Every exception of this package is a ConductorError."""

from __future__ import annotations


class ConductorError(Exception):
    """The base of all errors raised by this package."""


class APIError(ConductorError):
    """The server refused a request.

    ``status_code`` is the HTTP status and ``message`` the server's own words.
    A refused workflow definition lists every problem, one per line.
    """

    def __init__(self, status_code: int, message: str) -> None:
        super().__init__(status_code, message)
        self.status_code = status_code
        self.message = message

    def __str__(self) -> str:
        return f"HTTP {self.status_code}: {self.message}"


class NotFoundError(APIError):
    """HTTP 404: there is no such thing in this namespace."""


class ConflictError(APIError):
    """HTTP 409: it already exists, or has already finished."""


class ConnectionFailedError(ConductorError):
    """The server could not be reached, or the connection broke.

    After a request that changes something, this leaves open whether the server
    carried it out. Use an idempotency key where that matters.
    """


class WaitTimeoutError(ConductorError, TimeoutError):
    """It did not finish within the time given to ``wait``. It still runs."""


class NotATaskError(ConductorError):
    """A function of ``conductor_client.task`` was used outside a task."""


def api_error(status_code: int, message: str) -> APIError:
    cls = {404: NotFoundError, 409: ConflictError}.get(status_code, APIError)
    return cls(status_code, message)
