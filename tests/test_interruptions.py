"""What becomes of a connection and its ids if waiting, sending or a subscription ends early."""

from __future__ import annotations

import signal
import socket
import threading
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest

from tremula import Client, NotSentError, Request, cbor
from tremula.frame import HEADER_SIZE, Frame, FrameFlags, FrameType, parse_header

pytestmark = pytest.mark.skipif(
    not hasattr(signal, "pthread_kill"), reason="needs signals for a thread"
)


class Interrupted(BaseException):
    pass


class Peer:
    """The other end of a connection, which answers only when it is told to."""

    def __init__(self, sock: socket.socket) -> None:
        self.sock = sock
        self._stream = sock.makefile("rb")

    def receive(self) -> tuple[int, list[Any]]:
        _, _, frame_id, size = parse_header(self._stream.read(HEADER_SIZE))
        return frame_id, cbor.decode(self._stream.read(size))

    def send(
        self,
        frame_id: int,
        value: Any,
        kind: FrameType = FrameType.RESPONSE,
        flags: FrameFlags = FrameFlags.NONE,
    ) -> None:
        self.sock.sendall(Frame(kind, flags, frame_id, cbor.encode(value)).encode())


@pytest.fixture
def pair() -> Iterator[tuple[Client, Peer]]:
    ours, theirs = socket.socketpair()
    theirs.settimeout(5.0)
    client = Client(_sock=ours)
    yield client, Peer(theirs)
    client.close()
    theirs.close()


@pytest.fixture
def pool(pair: tuple[Client, Peer]) -> Iterator[ThreadPoolExecutor]:
    pool = ThreadPoolExecutor(1)
    yield pool
    # What still waits after a failure ends with the connection.
    pool.shutdown(wait=False)


@pytest.fixture
def interrupted() -> Iterator[Callable[[Callable[[], Any]], None]]:
    """Runs something that doesn't end, and interrupts it like Ctrl-C does."""

    def interrupt(_signal: int, _frame: Any) -> None:
        raise Interrupted

    def run(action: Callable[[], Any]) -> None:
        main = threading.get_ident()
        timer = threading.Timer(0.1, lambda: signal.pthread_kill(main, signal.SIGUSR1))
        timer.start()
        with pytest.raises(Interrupted):
            action()
        timer.join()

    former = signal.signal(signal.SIGUSR1, interrupt)
    yield run
    signal.signal(signal.SIGUSR1, former)


def _until(condition: Callable[[], bool]) -> None:
    deadline = time.monotonic() + 5.0
    while not condition():
        assert time.monotonic() < deadline
        time.sleep(0.005)


def test_an_id_is_not_used_again_before_the_late_reply(
    pair: tuple[Client, Peer],
    pool: ThreadPoolExecutor,
    interrupted: Callable[[Callable[[], Any]], None],
) -> None:
    client, peer = pair
    interrupted(lambda: client.get("a"))
    assert peer.receive()[0] == 1

    # As if all the others had been used since.
    client._next_id = 1
    second = pool.submit(client.get, "b")
    assert peer.receive() == (2, ["get", "b"])
    peer.send(1, "late")
    peer.send(2, "right")
    assert second.result(5.0) == "right"

    client._next_id = 1
    third = pool.submit(client.get, "c")
    assert peer.receive() == (1, ["get", "c"])
    peer.send(1, "again")
    assert third.result(5.0) == "again"


@pytest.mark.parametrize("refused", [False, True])
def test_a_subscription_that_nobody_has_got_is_ended(
    refused: bool,
    pair: tuple[Client, Peer],
    pool: ThreadPoolExecutor,
    interrupted: Callable[[Callable[[], Any]], None],
) -> None:
    client, peer = pair
    interrupted(lambda: client.watch("a"))
    assert peer.receive()[0] == 1

    client._next_id = 1
    other = pool.submit(client.get, "b")
    assert peer.receive()[0] == 2
    if refused:
        peer.send(1, {"code": "NOPERM", "message": "no"}, FrameType.ERROR)
    else:
        peer.send(1, {})
        peer.send(1, {"event": "set"}, FrameType.PUSH)
        frame_id, request = peer.receive()
        assert (request[0], request[2]) == ("unsubscribe", 1)
        assert 1 in client._subscriptions
        peer.send(frame_id, True)
    peer.send(2, "right")
    assert other.result(5.0) == "right"
    _until(lambda: not client._subscriptions and not client._pending)
    assert not client.closed


@pytest.mark.parametrize("end", [False, True])
def test_the_id_of_a_lagging_subscription_is_free_once_unsubscribe_is_answered(
    end: bool, pair: tuple[Client, Peer], pool: ThreadPoolExecutor
) -> None:
    client, peer = pair
    watching = pool.submit(client._subscribe, Request("watch", "a"), buffer_size=1)
    assert peer.receive()[0] == 1
    peer.send(1, {})
    sub = watching.result(5.0)
    for _ in range(3):
        peer.send(1, {"event": "change"}, FrameType.PUSH)
    unsubscribe_id, request = peer.receive()
    assert (request[0], request[2]) == ("unsubscribe", 1)
    assert sub.lagged
    if end:
        # The server has ended it at the same time.
        peer.send(1, {"event": "closed"}, FrameType.PUSH, FrameFlags.END_OF_STREAM)

    for free in (False, True):
        if free:
            peer.send(unsubscribe_id, not end)
            _until(lambda: not client._subscriptions)
        client._next_id = 1
        other = pool.submit(client.get, "b")
        frame_id, request = peer.receive()
        assert request == ["get", "b"]
        assert (frame_id == 1) == free
        peer.send(frame_id, "right")
        assert other.result(5.0) == "right"


LARGE = Request("set", "a", b"x" * 10_000_000)


@pytest.mark.parametrize(
    "send",
    [
        lambda client: client.call_request(LARGE),
        lambda client: client.send_no_reply(LARGE),
        lambda client: client.pipeline([LARGE]),
        lambda client: client._subscribe(LARGE),
    ],
)
def test_nothing_follows_a_part_of_a_frame(
    send: Callable[[Client], Any],
    pair: tuple[Client, Peer],
    interrupted: Callable[[Callable[[], Any]], None],
) -> None:
    client, _ = pair
    interrupted(lambda: send(client))
    assert client.closed
    with pytest.raises(NotSentError):
        client.get("a")


def test_what_cannot_be_encoded_leaves_nothing_behind(pair: tuple[Client, Peer]) -> None:
    client, _ = pair
    bad = Request("set", "a", object())
    for send in (client.call_request, client._subscribe, client.send_no_reply):
        with pytest.raises(Exception, match="encode|support|type"):
            send(bad)
    assert not client.closed
    assert not client._pending
    assert not client._subscriptions


def test_what_is_interrupted_before_it_is_sent_leaves_nothing_behind(
    pair: tuple[Client, Peer], interrupted: Callable[[Callable[[], Any]], None]
) -> None:
    client, _ = pair
    with client._write_lock:
        interrupted(lambda: client.get("a"))
        interrupted(lambda: client.watch("a"))
    assert not client.closed
    assert not client._pending
    assert not client._subscriptions
