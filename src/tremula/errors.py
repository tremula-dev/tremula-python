from __future__ import annotations


class TremulaError(Exception):
    """Base exception for all Tremula client errors."""


class ProtocolError(TremulaError):
    """Raised on malformed wire frames, invalid CBOR, or protocol violations."""


class NotSentError(TremulaError, OSError):
    """Raised when a request was not sent because the connection is closed."""


class ClientError(TremulaError):
    """Error returned by the Tremula server for a command."""

    def __init__(self, code: str, detail: str) -> None:
        self.code = code
        self.detail = detail
        super().__init__(f"{code} {detail}")

    @property
    def message(self) -> str:
        return self.detail


class WrongTypeError(ClientError):
    """Raised when an operation targets a value of the wrong type (`WRONGTYPE`)."""

    def __init__(self, detail: str) -> None:
        super().__init__("WRONGTYPE", detail)


class InvalidPathError(ClientError):
    """Raised when a path expression is malformed or disallowed (`INVALIDPATH`)."""

    def __init__(self, detail: str) -> None:
        super().__init__("INVALIDPATH", detail)


class OutOfMemoryError(ClientError):
    """Raised when the server memory limit is exceeded (`OOM`)."""

    def __init__(
        self,
        detail: str = "OOM command not allowed when used memory > 'maxmemory'",
    ) -> None:
        super().__init__("OOM", detail)


def error_from_code(code: str, detail: str) -> ClientError:
    """Instantiate the most specific ClientError subclass for a server error code."""
    if code == "WRONGTYPE":
        return WrongTypeError(detail)
    if code == "INVALIDPATH":
        return InvalidPathError(detail)
    if code == "OOM":
        return OutOfMemoryError(detail)
    return ClientError(code, detail)
