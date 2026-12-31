from __future__ import annotations

import datetime
import os
import socket
import subprocess
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any

import pytest

from tremula import (
    Client,
    ClientError,
    InvalidPathError,
    NotSentError,
    ProtocolError,
    Request,
    WrongTypeError,
    tremula_field,
)

DEFAULT_BIN = str(Path(__file__).resolve().parents[2] / "tremula" / "bin" / "tremula")
TREMULA_BIN = os.environ.get("TREMULA_BIN", DEFAULT_BIN)

pytestmark = pytest.mark.skipif(
    not Path(TREMULA_BIN).is_file() or not os.access(TREMULA_BIN, os.X_OK),
    reason=f"Tremula server binary not available at {TREMULA_BIN}",
)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _wait_ready(port: int, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with Client("127.0.0.1", port, connect_timeout=0.5) as c:
                if c.ping() == "pong":
                    return
        except Exception:
            time.sleep(0.05)
    raise RuntimeError(f"Tremula server on port {port} did not become ready")


def _stop_proc(proc: subprocess.Popen[bytes]) -> None:
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=5.0)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5.0)


@pytest.fixture(scope="module")
def standalone_port() -> Iterator[int]:
    port = _free_port()
    proc = subprocess.Popen(
        [
            TREMULA_BIN,
            f"--port={port}",
            "--workers=2",
            "--allow-unauthenticated",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        _wait_ready(port)
        yield port
    finally:
        _stop_proc(proc)


@pytest.fixture
def client(standalone_port: int) -> Iterator[Client]:
    with Client("127.0.0.1", standalone_port) as c:
        c.flush()
        yield c


def test_a_pipeline_that_cannot_be_encoded_leaves_the_connection_alone(
    client: Client,
) -> None:
    with pytest.raises(ProtocolError):
        client.pipeline([Request("set", "a", 1), Request("set", "b", object())])
    assert client.closed is False
    assert client.get("a") is None


def test_ping_hello_info_metrics_admin(client: Client) -> None:
    assert client.ping() == "pong"
    assert client.ping("hi") == "hi"

    hello = client.hello()
    assert hello["server"] == "tremula"
    assert hello["wire_version"] == 1
    assert hello["encoding"] == "cbor"

    assert isinstance(client.info(), dict)
    assert isinstance(client.metrics(), dict)
    assert client.dbsize() == 0
    assert isinstance(client.memory_stats(), dict)
    assert isinstance(client.shard_rules(), dict)
    assert isinstance(client.shard_stats(), list)

    route = client.shard_route("users.42.name")
    assert route["single_shard"] is True
    assert route["slot"] == 51


def test_tree_crud_filters_and_counters(client: Client) -> None:
    assert client.set("users.42", {"name": "Ada", "age": 36}) is True
    assert client.get("users.42.name") == "Ada"
    assert client.exists("users.42.name") is True
    assert client.type("users.42") == "map"
    assert set(client.children("users.42")) == {"name", "age"}

    meta = client.get_meta("users.42.name")
    assert meta is not None
    assert meta["value"] == "Ada"
    ver = meta["version"]

    # Conditional set with if_version / nx / xx
    assert client.set("users.42.name", "Grace", if_version=ver + 99) is False
    assert client.set("users.42.name", "Grace", if_version=ver) is True
    assert client.set("users.42.name", "Blocked", nx=True) is False
    assert client.set("users.42.missing", "Blocked", xx=True) is False

    # Merge
    assert client.merge("users.42", {"role": "admin"}) is True
    assert client.get("users.42") == {"name": "Grace", "age": 36, "role": "admin"}

    # Filter query
    client.set(
        "cart",
        [
            {"sku": "book", "qty": 1},
            {"sku": "pen", "qty": 3},
            {"sku": "mug", "qty": 2},
        ],
    )
    assert client.get("cart[?(@.qty > 1)].sku") == ["pen", "mug"]

    # Counters & toggle
    assert client.incr("cnt") == 1
    assert client.incr("cnt", 9) == 10
    assert client.decr("cnt", 3) == 7
    assert client.incr_float("score", 1.5) == 1.5
    assert client.incr_float("score", 2.25) == 3.75
    assert client.toggle("flag") is True
    assert client.toggle("flag") is False

    # Memory usage & top
    assert isinstance(client.memory_usage("users"), int)
    assert isinstance(client.memory_top(5), list)

    # Delete
    assert client.delete("users.42.role") == 1
    assert client.exists("users.42.role") is False


def test_ttl_expire_persist_touch(client: Client) -> None:
    client.set("temp", "val", ttl_ms=30_000)
    pttl = client.pttl("temp")
    assert 0 < pttl <= 30_000
    assert 0 < client.ttl("temp") <= 30

    assert client.persist("temp") is True
    assert client.pttl("temp") == -1

    assert client.expire("temp", idle_ttl_ms=10_000) is True
    assert client.touch("temp") is True
    assert client.pttl("missing_key") == -2


def test_batch_with_passing_and_failing_guards(client: Client) -> None:
    client.set("acct.balance", 100)
    res = client.batch(
        [
            Request("decr", "acct.balance", 40),
            Request("set", "acct.last", "withdraw"),
        ],
        guards=[{"path": "acct.balance", "op": ">=", "value": 40}],
    )
    assert res["committed"] is True
    assert res["results"] == [60, True]
    assert client.get("acct.balance") == 60

    failed = client.batch(
        [Request("decr", "acct.balance", 100)],
        guards=[{"path": "acct.balance", "op": ">=", "value": 100}],
    )
    assert failed["committed"] is False
    assert failed["failed_guard"] == 0
    assert client.get("acct.balance") == 60


def test_leases(client: Client) -> None:
    acq = client.lease_acquire("locks.job1", ttl_ms=5000, owner="worker-a")
    assert acq["acquired"] is True
    fence1 = acq["fence"]

    # Second owner cannot acquire while held
    acq2 = client.lease_acquire("locks.job1", ttl_ms=5000, owner="worker-b")
    assert acq2["acquired"] is False

    # Renew advances fence
    ren = client.lease_renew("locks.job1", fence=fence1, ttl_ms=5000)
    assert ren["renewed"] is True
    fence2 = ren["fence"]
    assert fence2 != fence1

    assert client.lease_release("locks.job1", fence=fence2) is True


def test_lists_sets_zsets(client: Client) -> None:
    # Lists
    assert client.list_push("q", ["b", "c"]) == 2
    assert client.list_push("q", ["a"], left=True) == 3
    assert client.list_len("q") == 3
    assert client.list_range("q", 0, -1) == ["a", "b", "c"]
    assert client.list_pop("q", left=True) == "a"
    assert client.list_pop("q") == "c"

    # Sets (CBOR Tag 258)
    assert client.set_add("tags", ["py", "cbor", "fast"]) == 3
    members = client.set_members("tags")
    assert isinstance(members, set)
    assert members == {"py", "cbor", "fast"}
    assert client.set_is_member("tags", "py") is True
    assert client.set_card("tags") == 3
    assert client.set_rem("tags", ["fast"]) == 1
    assert client.set_card("tags") == 2

    # Sorted sets
    assert client.zset_add("lb", [("alice", 10), ("bob", 25), ("carol", 15)]) == 3
    assert client.zset_add("lb", "dave", 5) == 1
    assert client.zset_card("lb") == 4
    assert client.zset_score("lb", "bob") == 25.0
    assert client.zset_rank("lb", "dave") == 0
    assert client.zset_rank("lb", "bob", reverse=True) == 0
    assert [e["member"] for e in client.zset_range("lb", 0, -1)] == [
        "dave",
        "alice",
        "carol",
        "bob",
    ]
    assert [
        e["member"] for e in client.zset_range_by_score("lb", min=10, max=20)
    ] == ["alice", "carol"]
    assert client.zset_incr("lb", "alice", 20) == 30.0
    assert client.zset_pop_min("lb", 1)[0]["member"] == "dave"
    assert client.zset_pop_max("lb", 1)[0]["member"] == "alice"
    assert client.zset_rem("lb", ["carol"]) == 1


def test_streams_and_consumer_groups(client: Client) -> None:
    id1 = client.stream_add("events", {"kind": "signup", "n": 1})
    id2 = client.stream_add("events", {"kind": "order", "n": 2})
    id3 = client.stream_add("events", {"kind": "logout", "n": 3})
    assert client.stream_len("events") == 3

    entries = client.stream_range("events", "-", "+", count=2)
    assert len(entries) == 2
    assert entries[0]["id"] == id1

    assert client.stream_group_create("events", "workers", start="0-0") is True
    read_entries = client.stream_group_read("events", "workers", "c1", count=2)
    assert [e["id"] for e in read_entries] == [id1, id2]

    pending = client.stream_group_pending("events", "workers", "c1")
    assert len(pending) == 2

    assert client.stream_group_ack("events", "workers", [id1, id2]) == 2
    assert client.stream_group_pending("events", "workers", "c1") == []

    # Trim
    removed = client.stream_trim("events", max_len=1)
    assert removed == 2
    assert client.stream_len("events") == 1
    assert client.stream_range("events")[0]["id"] == id3


def test_bloom_hll_ts_bitmaps_indexes(client: Client) -> None:
    # Bloom
    assert client.bloom_add("bf", ["apple", "banana"], capacity=1000, error_rate=0.01) == 2
    assert client.bloom_exists("bf", "apple") is True
    assert client.bloom_exists("bf", "cherry") is False
    bf_info = client.bloom_info("bf")
    assert bf_info is not None and bf_info["count"] == 2

    # HLL
    client.hll_add("hll.a", ["u1", "u2", "u3"])
    client.hll_add("hll.b", ["u3", "u4", "u5"])
    assert client.hll_count("hll.a") == 3
    merged = client.hll_merge("hll.merged", ["hll.a", "hll.b"])
    assert merged == 5

    # Time Series
    client.ts_add("ts.cpu", 10.0, timestamp_ms=1000)
    client.ts_add("ts.cpu", 20.0, timestamp_ms=1500)
    client.ts_add("ts.cpu", 30.0, timestamp_ms=2000)
    assert client.ts_len("ts.cpu") == 3
    assert client.ts_latest("ts.cpu") == [2000, 30.0]
    assert len(client.ts_range("ts.cpu", from_ms=1000, to_ms=2000)) == 3
    agg = client.ts_aggregate("ts.cpu", "avg", bucket_ms=1000)
    assert agg == [[1000, 15.0], [2000, 30.0]]

    # Bitmaps
    assert client.bit_set("bits.a", 0, 1) == 0
    assert client.bit_set("bits.a", 7, 1) == 0
    assert client.bit_get("bits.a", 7) == 1
    assert client.bit_count("bits.a") == 2
    client.bit_set("bits.b", 7, 1)
    assert client.bit_op("bits.and", "and", ["bits.a", "bits.b"]) >= 1
    assert client.bit_count("bits.and") == 1

    # Secondary Indexes
    client.set("people.p1", {"city": "Toronto", "name": "Ada"})
    client.set("people.p2", {"city": "Ottawa", "name": "Bob"})
    client.set("people.p3", {"city": "Toronto", "name": "Cara"})
    idx = client.index_create("by_city", "people", "city")
    assert idx["name"] == "by_city"
    assert any(i["name"] == "by_city" for i in client.index_list())
    paths = client.index_query("by_city", "Toronto")
    assert set(paths) == {"people.p1", "people.p3"}
    with_vals = client.index_query("by_city", "Toronto", include_values=True)
    assert set(with_vals.keys()) == {"people.p1", "people.p3"}
    assert client.index_drop("by_city") is True


def test_prepare_path_pipeline_no_reply_and_errors(client: Client) -> None:
    # Prepared path ("PH" 6-byte handle)
    handle = client.prepare_path("doc.title")
    assert isinstance(handle, bytes)
    assert len(handle) == 6
    assert handle[:2] == b"PH"

    assert client.set(handle, "Tremula") is True
    assert client.get(handle) == "Tremula"

    # Pipeline
    results = client.pipeline(
        [
            Request("set", "p.a", 1),
            Request("incr", "p.a", 4),
            Request("get", "p.a"),
            ("set", "p.b", "ok"),
            ("get", "p.b"),
        ]
    )
    assert results == [True, 5, 5, True, "ok"]

    # send_no_reply
    client.send_no_reply("incr", "nr.hits")
    client.send_no_reply("incr", "nr.hits", 2)
    # Subsequent sync request sees all prior requests in order
    assert client.get("nr.hits") == 3

    # Concurrent requests sharing one connection
    out: dict[int, int] = {}

    def worker(i: int) -> None:
        client.set(f"conc.k{i}", i)
        out[i] = client.get(f"conc.k{i}")

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert out == {i: i for i in range(16)}

    # Errors
    client.set("strval", "hello")
    with pytest.raises(WrongTypeError) as exc_info:
        client.list_push("strval", ["x"])
    assert exc_info.value.code == "WRONGTYPE"

    with pytest.raises(InvalidPathError) as exc_info2:
        client.set("a.*.b", 1)
    assert exc_info2.value.code == "INVALIDPATH"


def test_closed_client_raises_not_sent_error(standalone_port: int) -> None:
    c = Client("127.0.0.1", standalone_port)
    assert c.ping() == "pong"
    c.close()
    assert c.closed is True
    with pytest.raises(NotSentError):
        c.ping()
    with pytest.raises(NotSentError):
        c.send_no_reply("incr", "x")


def test_live_subscriptions(client: Client) -> None:
    # watch
    wsub = client.watch("watched")
    assert wsub.ack == {"path": "watched"}
    client.set("watched.x", 42)
    ev = wsub.receive(timeout=2.0)
    assert ev is not None
    assert ev["kind"] == "watch"
    assert ev["event"] == "change"
    assert ev["path"] == "watched.x"
    assert ev["value"] == 42
    assert client.unsubscribe(wsub) is True
    assert wsub.closed is True

    # stream_follow
    ssub = client.stream_follow("live_stream", after="$")
    entry_id = client.stream_add("live_stream", {"msg": "hello"})
    sev = ssub.receive(timeout=2.0)
    assert sev is not None
    assert sev["kind"] == "stream"
    assert sev["event"] == "entry"
    assert sev["id"] == entry_id
    assert sev["payload"] == {"msg": "hello"}
    assert client.unsubscribe(ssub) is True

    # live_query
    client.set("items", [{"name": "a", "active": True}])
    lq = client.live_query("items[?(@.active == true)].name")
    initial = lq.receive(timeout=2.0)
    assert initial is not None
    assert initial["kind"] == "live_query"
    assert initial["event"] == "initial"
    assert initial["value"] == ["a"]

    client.set(
        "items",
        [{"name": "a", "active": True}, {"name": "b", "active": True}],
    )
    update = lq.receive(timeout=2.0)
    assert update is not None
    assert update["kind"] == "live_query"
    assert update["event"] == "update"
    assert update["value"] == ["a", "b"]
    assert client.unsubscribe(lq) is True


def test_acl_authentication() -> None:
    port = _free_port()
    proc = subprocess.Popen(
        [
            TREMULA_BIN,
            f"--port={port}",
            "--workers=2",
            "--acl=secret:admin:*=rwsa",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        _wait_ready(port)

        # Unauthenticated data command rejected with NOAUTH
        with Client("127.0.0.1", port) as c:
            with pytest.raises(ClientError) as exc_info:
                c.get("foo")
            assert exc_info.value.code == "NOAUTH"

            res = c.auth("secret")
            assert res["authenticated"] is True
            assert res["name"] == "admin"
            assert c.set("foo", "bar") is True
            assert c.get("foo") == "bar"

        # Auto-auth via token constructor argument
        with Client("127.0.0.1", port, token="secret") as c2:
            assert c2.get("foo") == "bar"
    finally:
        _stop_proc(proc)


class _SessionRole(Enum):
    ADMIN = "admin"
    USER = "user"


@dataclass
class _SessionDevice:
    name: str
    trusted: bool = True


@dataclass
class _Session:
    user_id: str = tremula_field(name="userId")
    role: _SessionRole = _SessionRole.USER
    views: int = 0
    tags: set[str] = field(default_factory=set)
    devices: list[_SessionDevice] = field(default_factory=list)
    created_at: datetime.datetime = field(
        default_factory=lambda: datetime.datetime(
            2026, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc
        )
    )
    token_hash: bytes = b""
    note: str | None = tremula_field(default=None, omit_none=True)


@dataclass
class _SessionPatch:
    role: _SessionRole | None = tremula_field(default=None, omit_none=True)
    note: str | None = tremula_field(default=None, omit_none=True)


class _DuckPydanticSession:
    def __init__(self, *, user_id: str, views: int) -> None:
        self.user_id = user_id
        self.views = views

    def model_dump(self, *, by_alias: bool = False) -> dict[str, Any]:
        key = "userId" if by_alias else "user_id"
        return {key: self.user_id, "views": self.views}

    @classmethod
    def model_validate(cls, data: Any) -> _DuckPydanticSession:
        return cls(user_id=str(data["userId"]), views=int(data["views"]))


def test_object_mapping_standalone(client: Client) -> None:
    assert client.get_as("sessions.missing", _Session) is None

    created = datetime.datetime(2026, 5, 10, 14, 20, 0, tzinfo=datetime.timezone.utc)
    session = _Session(
        user_id="ada",
        role=_SessionRole.ADMIN,
        views=1,
        tags={"web", "eu"},
        devices=[_SessionDevice("laptop"), _SessionDevice("phone", trusted=False)],
        created_at=created,
        token_hash=b"\xde\xad\xbe\xef",
    )

    assert client.set_model("sessions.s1", session, ttl_s=60) is True
    # Verify wire rename on server
    assert client.get("sessions.s1.userId") == "ada"

    # Surgical in-place mutations on the stored object
    assert client.incr("sessions.s1.views", 4) == 5
    assert client.merge("sessions.s1", _SessionPatch(note="vip")) is True

    loaded = client.get_as("sessions.s1", _Session)
    assert loaded is not None
    assert loaded.user_id == "ada"
    assert loaded.role is _SessionRole.ADMIN
    assert loaded.views == 5
    assert loaded.tags == {"web", "eu"}
    assert loaded.devices == [
        _SessionDevice("laptop", True),
        _SessionDevice("phone", False),
    ]
    assert loaded.created_at == created
    assert loaded.token_hash == b"\xde\xad\xbe\xef"
    assert loaded.note == "vip"

    # Passing dataclass & duck-typed Pydantic model directly to `set()`
    assert client.set("sessions.s2", _Session(user_id="grace", views=10)) is True
    loaded2 = client.get_as("sessions.s2", _Session)
    assert loaded2 is not None and loaded2.user_id == "grace" and loaded2.views == 10

    assert client.set("sessions.p1", _DuckPydanticSession(user_id="linus", views=3)) is True
    assert client.incr("sessions.p1.views") == 4
    p_loaded = client.get_as("sessions.p1", _DuckPydanticSession)
    assert p_loaded is not None
    assert p_loaded.user_id == "linus"
    assert p_loaded.views == 4
