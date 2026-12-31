from __future__ import annotations

import threading

from tremula import Subscription


def test_subscription_receive_timeout_and_iteration() -> None:
    sub = Subscription(sub_id=7, path="orders", buffer_size=4)
    assert sub.id == 7
    assert sub.path == "orders"
    assert sub.closed is False
    assert sub.lagged is False

    # Empty receive times out cleanly
    assert sub.receive(timeout=0.01) is None

    assert sub._deliver({"n": 1}) is True
    assert sub._deliver({"n": 2}) is True
    sub._close()
    assert sub.closed is True

    # Drains buffered events in order before ending iteration
    assert list(sub) == [{"n": 1}, {"n": 2}]
    assert sub.receive(timeout=0.01) is None


def test_subscription_lagged_closes_and_wakes_waiters() -> None:
    sub = Subscription(sub_id=8, path="fast", buffer_size=2)
    assert sub._deliver({"n": 1}) is True
    assert sub._deliver({"n": 2}) is True
    # Third event overflows buffer -> marks lagged & closes
    assert sub._deliver({"n": 3}) is False
    assert sub.lagged is True
    assert sub.closed is True
    assert list(sub) == [{"n": 1}, {"n": 2}]


def test_subscription_blocking_receive_woken_by_producer() -> None:
    sub = Subscription(sub_id=9, path="stream", buffer_size=4)
    received: list[object] = []

    def consumer() -> None:
        for ev in sub:
            received.append(ev)

    t = threading.Thread(target=consumer)
    t.start()
    sub._deliver({"a": 1})
    sub._deliver({"a": 2})
    sub._close()
    t.join(timeout=2.0)
    assert not t.is_alive()
    assert received == [{"a": 1}, {"a": 2}]
