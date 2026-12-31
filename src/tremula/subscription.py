from __future__ import annotations

import threading
import time
from collections import deque
from collections.abc import Iterator
from typing import Any


class Subscription:
    """Thread-safe bounded push subscription opened by watch/stream_follow/live_query.

    Supports blocking `receive(timeout=...)` and direct iteration (`for event in sub:`).
    When the subscription ends (via `unsubscribe`, server `END_OF_STREAM`, disconnect, or
    consumer lag), `receive()` drains any buffered events and then returns `None`.
    """

    def __init__(self, sub_id: int, path: str, buffer_size: int = 64) -> None:
        if buffer_size < 1:
            raise ValueError("buffer_size must be >= 1")
        self.id = sub_id
        self.path = path
        self.ack: Any = None
        self._maxsize = buffer_size
        self._buf: deque[Any] = deque()
        self._closed = False
        self._lagged = False
        # Of the client: whether the server is done with it, and how many are asking it to be.
        self._ended = False
        self._unsubscribing = 0
        self._cond = threading.Condition()

    @property
    def closed(self) -> bool:
        with self._cond:
            return self._closed

    @property
    def lagged(self) -> bool:
        with self._cond:
            return self._lagged

    def _acknowledge(self, ack: Any) -> None:
        self.ack = ack

    def _deliver(self, event: Any) -> bool:
        """Non-blocking delivery called by the connection reader thread.

        Returns False if the buffer is full, marking the subscription lagged and closing it.
        """
        with self._cond:
            if self._closed:
                return True
            if len(self._buf) >= self._maxsize:
                self._lagged = True
                self._closed = True
                self._cond.notify_all()
                return False
            self._buf.append(event)
            self._cond.notify()
            return True

    def _close(self) -> None:
        with self._cond:
            if not self._closed:
                self._closed = True
                self._cond.notify_all()

    def receive(self, timeout: float | None = None) -> Any | None:
        """Block until the next event arrives, or return None on timeout or close."""
        with self._cond:
            if self._buf:
                return self._buf.popleft()
            if self._closed:
                return None

            if timeout is None:
                while not self._buf and not self._closed:
                    self._cond.wait()
            else:
                deadline = time.monotonic() + timeout
                while not self._buf and not self._closed:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return None
                    self._cond.wait(remaining)

            if self._buf:
                return self._buf.popleft()
            return None

    def _next_item(self) -> tuple[bool, Any]:
        with self._cond:
            while not self._buf and not self._closed:
                self._cond.wait()
            if self._buf:
                return True, self._buf.popleft()
            return False, None

    def __iter__(self) -> Iterator[Any]:
        while True:
            has_item, item = self._next_item()
            if not has_item:
                return
            yield item
