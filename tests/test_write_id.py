from __future__ import annotations

import threading

from tremula import Request, WriteId, WriteIds


def test_write_ids_monotonicity_and_oldest_tracking() -> None:
    wids = WriteIds("sess-1")

    w1 = wids.take()
    assert w1 == WriteId("sess-1", 1, 1)
    assert w1.to_value() == ["sess-1", 1, 1]

    w2 = wids.take()
    assert w2 == WriteId("sess-1", 2, 1)

    w3 = wids.take()
    assert w3 == WriteId("sess-1", 3, 1)

    # Answer out-of-order: answering #2 keeps oldest at 1
    wids.answered(w2)
    w4 = wids.take()
    assert w4 == WriteId("sess-1", 4, 1)

    # Answering #1 advances oldest past #2 (already answered) to #3
    wids.answered(w1)
    w5 = wids.take()
    assert w5 == WriteId("sess-1", 5, 3)

    # Answering all remaining resets oldest to next taken id
    wids.answered(w3)
    wids.answered(w4)
    wids.answered(w5)
    w6 = wids.take()
    assert w6 == WriteId("sess-1", 6, 6)


def test_write_id_attach_does_not_mutate_original_request() -> None:
    original = Request("set", "a.b", 1, {"ttl_ms": 5000})
    wid = WriteId("sess-x", 7, 5)
    attached = wid.attach(original)

    assert original.opts == {"ttl_ms": 5000}
    assert attached.opts == {"ttl_ms": 5000, "write_id": ["sess-x", 7, 5]}
    assert attached.op == "set"
    assert attached.path == "a.b"
    assert attached.value == 1


def test_write_ids_thread_safety() -> None:
    wids = WriteIds("concurrent")
    taken: list[WriteId] = []
    lock = threading.Lock()

    def worker() -> None:
        for _ in range(100):
            wid = wids.take()
            with lock:
                taken.append(wid)
            wids.answered(wid)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    numbers = [w.number for w in taken]
    assert len(numbers) == 800
    assert sorted(numbers) == list(range(1, 801))
    assert all(w.oldest <= w.number for w in taken)
