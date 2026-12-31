from __future__ import annotations

import datetime
import socket
import threading
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from enum import Enum
from typing import Any

import pytest

from tremula import (
    WRITE_OPS,
    Client,
    ClientError,
    ClusterClient,
    IdentifiedClient,
    IdentifiedClusterClient,
    NotSentError,
    Request,
    cbor,
)
from tremula.client import _ConnectionOperationsMixin, _OperationsMixin
from tremula.frame import HEADER_SIZE, Frame, FrameFlags, FrameType, parse_header

ANN = {"user": "ann", "roles": ["a", 1]}


class FakeServer:
    """Records requests, and answers each with something that the client accepts."""

    def __init__(self) -> None:
        self.seen: list[tuple[str, Any, Any, dict[str, Any], bool]] = []
        # What to do with the next requests instead: "TRYAGAIN", "hang up",
        # "ignore", or "ok".
        self.failures: list[str] = []
        self.connections = 0
        # The nodes of its cluster.
        self.nodes = [self]
        self._listener = socket.create_server(("127.0.0.1", 0))
        self.port: int = self._listener.getsockname()[1]
        self._sockets: list[socket.socket] = []
        threading.Thread(target=self._accept, daemon=True).start()

    def close(self) -> None:
        # Also ends an `accept` that is waiting.
        try:
            self._listener.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self._listener.close()
        for sock in self._sockets:
            sock.close()

    def take(self, count: int) -> list[tuple[str, Any, Any, dict[str, Any], bool]]:
        seen = self.seen[:]
        self.seen.clear()
        assert len(seen) == count, seen
        return seen

    def _accept(self) -> None:
        while True:
            try:
                sock, _ = self._listener.accept()
            except OSError:
                return
            self._sockets.append(sock)
            self.connections += 1
            threading.Thread(target=self._serve, args=(sock,), daemon=True).start()

    def _serve(self, sock: socket.socket) -> None:
        with sock, sock.makefile("rb") as stream:
            while len(header := stream.read(HEADER_SIZE)) == HEADER_SIZE:
                _, flags, frame_id, size = parse_header(header)
                parts = cbor.decode(stream.read(size))
                op, path, value, opts = parts + [None] * (4 - len(parts))
                if op == "cluster.topology" and opts is None:
                    # The client asks for this itself, on behalf of nobody.
                    self._reply(sock, FrameType.RESPONSE, frame_id, self._topology())
                    continue
                no_reply = bool(flags & FrameFlags.NO_REPLY)
                self.seen.append((op, path, value, opts or {}, no_reply))
                failure = self.failures.pop(0) if self.failures else None
                if failure == "hang up":
                    sock.shutdown(socket.SHUT_RDWR)
                    return
                if no_reply or failure == "ignore":
                    continue
                if failure == "TRYAGAIN":
                    error = {"code": failure, "message": "not now"}
                    self._reply(sock, FrameType.ERROR, frame_id, error)
                else:
                    self._reply(sock, FrameType.RESPONSE, frame_id, self._answer(op))

    @staticmethod
    def _reply(sock: socket.socket, kind: FrameType, frame_id: int, value: Any) -> None:
        sock.sendall(Frame(kind, FrameFlags.NONE, frame_id, cbor.encode(value)).encode())

    @staticmethod
    def _answer(op: str) -> Any:
        answers = {
            "path.prepare": b"PH\0\0\0\x01",
            "plugin.put": {"digest": "abc"},
            "plugin.prune": {"deleted": ["abc"]},
            "pttl": 1,
        }
        return answers.get(op, {})

    def _topology(self) -> dict[str, Any]:
        return {
            "epoch": 1,
            "slot_count": 256,
            "default_depth": 1,
            "rules": {},
            "nodes": {
                f"n{i}": {"host": "127.0.0.1", "port": node.port}
                for i, node in enumerate(self.nodes, 1)
            },
            "slots": [{"primary": "n1", "in_sync": []}] * 256,
        }


@pytest.fixture
def server() -> Iterator[FakeServer]:
    fake = FakeServer()
    yield fake
    fake.close()


@pytest.fixture
def client(server: FakeServer) -> Iterator[Client]:
    with Client("127.0.0.1", server.port) as c:
        yield c


@pytest.fixture
def cluster(server: FakeServer) -> Iterator[ClusterClient]:
    with ClusterClient([("127.0.0.1", server.port)]) as c:
        yield c


def _methods(cls: type) -> set[str]:
    return {
        name
        for name in dir(cls)
        if not name.startswith("_") and callable(getattr(cls, name))
    }


SENDING = {"call", "call_request"}
SHARED = _methods(_OperationsMixin) - SENDING
CONNECTION = _methods(_ConnectionOperationsMixin) - SHARED - SENDING

NO_ARGUMENTS = [
    "hello", "info", "metrics", "dbsize", "flush", "memory_stats", "shard_rules",
    "shard_stats", "cluster_topology", "cluster_upgrade", "index_list", "save",
    "plugin_list", "plugin_prune",
]  # fmt: skip
ARGUMENTS: dict[str, tuple[Any, ...]] = {
    **{name: () for name in NO_ARGUMENTS},
    "ping": ("x",),
    "cluster_drain": ("n1",),
    "memory_top": (1,),
    "index_drop": ("x",),
    "index_create": ("x", "a", "b"),
    "index_query": ("x", 1),
    "shard_set_depth": ("a", 2),
    "get_as": ("a.b", dict),
    "set": ("a.b", 1),
    "set_model": ("a.b", 1),
    "merge": ("a.b", {"x": 1}),
    "incr": ("a.b", 2),
    "decr": ("a.b", 2),
    "incr_float": ("a.b", 2),
    "batch": ([Request("set", "a.b", 1)],),
    "lease_acquire": ("a.b", 1, "x"),
    "lease_renew": ("a.b", 1, 1),
    "lease_release": ("a.b", 1),
    "zset_add": ("a.b", "x", 1),
    "zset_incr": ("a.b", "x", 1),
    "stream_group_create": ("a.b", "g"),
    "stream_group_read": ("a.b", "g", "c"),
    "stream_group_ack": ("a.b", "g", ["1-1"]),
    "stream_group_pending": ("a.b", "g"),
    "ts_add": ("a.b", 1),
    "ts_aggregate": ("a.b", "sum", 1),
    "bit_get": ("a.b", 1),
    "bit_set": ("a.b", 1, 1),
    "bit_op": ("a.b", "or", ["a.c"]),
    "call_method": ("a.b", {"x": 1}),
    "gate_check": ("a.b", 5),
    "plugin_put": (b"x",),
    "plugin_attach": ("a.*", "x"),
    "plugin_roll_back": ("a.*", "x"),
    "plugin_detach": ("a.*", "x"),
}
WITH_A_SECOND = {
    "list_push", "set_add", "set_rem", "set_is_member", "zset_rem", "zset_score", "zset_rank",
    "bloom_add", "bloom_exists", "hll_add", "hll_merge", "stream_add",
}  # fmt: skip


def _arguments(name: str) -> tuple[Any, ...]:
    return ARGUMENTS.get(name, ("a.b", ["x"]) if name in WITH_A_SECOND else ("a.b",))


@pytest.mark.parametrize("kind", ["client", "cluster"])
def test_every_operation_has_the_identity(
    kind: str, server: FakeServer, request: pytest.FixtureRequest
) -> None:
    plain = request.getfixturevalue(kind)
    view = plain.with_identity(ANN)
    names = SHARED | CONNECTION if kind == "client" else SHARED
    assert len(names) > 90
    for name in sorted(names):
        getattr(view, name)(*_arguments(name))
        [(op, path, value, opts, no_reply)] = server.take(1)
        assert opts.pop("identity") == ANN, name

        if name == "cluster_topology":
            continue
        getattr(plain, name)(*_arguments(name))
        [same] = server.take(1)
        assert "identity" not in same[3], name
        # Otherwise, both are the same.
        assert (opts.pop("write_id", None) is None) == (same[3].pop("write_id", None) is None)
        assert (op, path, value, opts, no_reply) == same, name


def test_every_other_way_of_sending_has_the_identity(
    server: FakeServer, client: Client, cluster: ClusterClient
) -> None:
    view = client.with_identity(ANN)
    view.call("get", "a", params=[1])
    view.call(Request("get", "a"))
    view.call_request(Request("get", "a"))
    view.pipeline([Request("get", "a"), ("incr", "b", None, {"x": 1}), ["get", "c"]])
    view.send_no_reply("incr", "a", 2, {"consistency": "eventual"})
    view.send_no_reply(Request("incr", "a"))
    view.ping()
    seen = server.take(9)
    assert [r[3]["identity"] for r in seen] == [ANN] * 9
    assert seen[0][3]["params"] == [1]
    assert seen[4][3]["x"] == 1
    assert [r[4] for r in seen] == [False] * 6 + [True, True, False]
    assert seen[6][2] == 2
    assert seen[6][3]["consistency"] == "eventual"

    clustered = cluster.with_identity(ANN)
    clustered.call("get", "a", params=[1])
    clustered.call(Request("get", "a"))
    clustered.call_request(Request("set", "a", 1))
    clustered.pipeline([Request("get", "a"), ("set", "b", 1), ["call", "c.go"]])
    for op, _, _, opts, _ in server.take(6):
        assert opts["identity"] == ANN
        assert ("write_id" in opts) == (op in WRITE_OPS)


def test_a_batch_has_it_as_a_whole(
    server: FakeServer, client: Client, cluster: ClusterClient
) -> None:
    for view in (client.with_identity(ANN), cluster.with_identity(ANN)):
        view.batch([Request("set", "a.b", 1)], guards=[{"path": "a.c"}])
        [(_, _, value, opts, _)] = server.take(1)
        assert opts["identity"] == ANN
        assert value == [["set", "a.b", 1]]


@pytest.mark.parametrize("failure", ["TRYAGAIN", "hang up"])
def test_a_cluster_client_repeats_requests_with_it(
    failure: str, server: FakeServer, cluster: ClusterClient
) -> None:
    view = cluster.with_identity("ann")
    actions: list[Any] = [
        lambda: view.get("a"),
        lambda: view.set("a", 1),
        lambda: view.call_method("a.go"),
        lambda: view.pipeline([Request("set", "a", 1)]),
    ]
    for i, action in enumerate(actions):
        server.failures.append(failure)
        action()
        first, second = server.take(2)
        assert first[3]["identity"] == "ann"
        assert first == second
        assert ("write_id" in first[3]) == (i > 0)


def test_nothing_replaces_it(
    server: FakeServer, client: Client, cluster: ClusterClient
) -> None:
    identity = {"user": "ann"}
    view = client.with_identity(identity)
    clustered = cluster.with_identity(identity)
    identity["user"] = "root"
    for other in ("bob", None):
        opts = {"identity": other}
        req = Request("get", "a", None, opts)
        view.call("get", "a", None, opts)
        view.call(req)
        view.call_request(req)
        view.pipeline([req, ("get", "a", None, opts)])
        view._subscribe(Request("watch", "a", None, opts))
        view.send_no_reply("get", "a", None, opts)
        view.send_no_reply(req)
        view.ping()
        clustered.call("get", "a", None, opts)
        clustered.call_request(Request("set", "a", 1, opts))
        clustered.pipeline([req])
        assert [r[3]["identity"] for r in server.take(12)] == [{"user": "ann"}] * 12
        assert opts == {"identity": other}


def test_nobody_is_refused_and_anything_else_is_not(
    server: FakeServer, client: Client, cluster: ClusterClient
) -> None:
    class Nobody(Enum):
        VALUE = None

    class Model:
        def model_dump(self, **_: Any) -> None:
            return None

    for nobody in (None, Nobody.VALUE, Model()):
        for target in (client, cluster):
            with pytest.raises(ValueError, match="can't be None"):
                target.with_identity(nobody)

    @dataclass
    class User:
        id: int

    epoch = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
    for identity in ("", 0, False, 1.5, b"", b"x", [], {}, {"a"}, epoch):
        client.with_identity(identity).get("a")
        [(_, _, _, opts, _)] = server.take(1)
        assert opts["identity"] == identity
        assert type(opts["identity"]) is type(identity)
    client.with_identity(User(5)).get("a")
    assert server.take(1)[0][3]["identity"] == {"id": 5}


def test_views_are_independent_of_each_other(server: FakeServer, client: Client) -> None:
    def work(i: int) -> None:
        who = client if i % 3 == 0 else client.with_identity(i % 3)
        who.get(f"k{i}")

    with ThreadPoolExecutor(8) as pool:
        list(pool.map(work, range(60)))
    for _, path, _, opts, _ in server.take(60):
        i = int(path[1:])
        assert opts == ({} if i % 3 == 0 else {"identity": i % 3})


def test_a_view_has_nothing_that_would_work_without_it(client: Client) -> None:
    own = {"pipeline", "send_no_reply", "unsubscribe"}
    assert _methods(IdentifiedClient) == SHARED | CONNECTION | SENDING | own
    assert _methods(IdentifiedClusterClient) == SHARED | SENDING | {"pipeline"}
    view = client.with_identity("ann")
    for name in ("close", "auth", "with_identity", "__enter__"):
        assert not hasattr(view, name)
    assert not client.closed


def test_only_what_is_given_is_sent(server: FakeServer, client: Client) -> None:
    client.plugin_attach("a.*", "x")
    client.plugin_attach(
        "a.*", "x", "c", "s", report=True, instructions=5, isolated=False, force=True
    )
    client.plugin_attach("a.*", "x", report=False, force=False)
    client.plugin_roll_back("a.*", "x")
    client.plugin_roll_back("a.*", "x", force=True)
    client.plugin_detach("a.*", "x")
    base = {"pattern": "a.*", "name": "x"}
    everything = {
        "component": "c", "settings": "s", "mode": "report",
        "instructions": 5, "isolated": False, "force": True,
    }  # fmt: skip
    assert [r[:4] for r in server.take(6)] == [
        ("plugin.attach", None, None, base),
        ("plugin.attach", None, None, {**base, **everything}),
        ("plugin.attach", None, None, {**base, "mode": "enforce"}),
        ("plugin.attach", None, None, {**base, "former": True}),
        ("plugin.attach", None, None, {**base, "former": True, "force": True}),
        ("plugin.detach", None, None, base),
    ]

    assert client.plugin_put(b"x") == "abc"
    assert client.plugin_prune() == ["abc"]
    client.gate_check()
    client.call_method("a.b.go")
    client.call_method("a.b.go", {"n": 1}, consistency="eventual")
    assert [r[:4] for r in server.take(5)[2:]] == [
        ("gate.check", ".", None, {"examples": 20}),
        ("call", "a.b.go", None, {}),
        ("call", "a.b.go", {"n": 1}, {"consistency": "eventual"}),
    ]


BACK = Request("plugin.attach", opts={"pattern": "a.*", "name": "x", "former": True})
WRITE = Request("set", "a", 1)


def _ops(server: FakeServer) -> list[str]:
    ops = [r[0] for r in server.seen]
    server.seen.clear()
    return ops


@pytest.mark.parametrize("failure", ["TRYAGAIN", "hang up"])
def test_a_roll_back_is_sent_only_once_if_it_may_have_been_carried_out(
    failure: str, server: FakeServer, cluster: ClusterClient
) -> None:
    actions: list[Any] = [
        lambda: cluster.plugin_roll_back("a.*", "x"),
        lambda: cluster.with_identity("ann").plugin_roll_back("a.*", "x", force=True),
        lambda: cluster.call("plugin.attach", opts=BACK.opts),
        lambda: cluster.call_request(BACK),
        lambda: cluster.pipeline([BACK]),
    ]
    for action in actions:
        server.failures.append(failure)
        with pytest.raises(ClientError if failure == "TRYAGAIN" else OSError):
            action()
        assert _ops(server) == ["plugin.attach"]
    # Attaching one twice does no harm.
    server.failures.append(failure)
    cluster.plugin_attach("a.*", "x")
    assert _ops(server) == ["plugin.attach"] * 2


def test_a_roll_back_is_repeated_if_there_was_no_connection(
    server: FakeServer, cluster: ClusterClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    get = cluster._peers.get
    for action in (lambda: cluster.call(BACK), lambda: cluster.pipeline([BACK, WRITE])):
        attempts = 0

        def refuse_once(node: Any) -> Client:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise ConnectionRefusedError("refused")
            return get(node)

        monkeypatch.setattr(cluster._peers, "get", refuse_once)
        action()
        assert attempts > 1
        assert _ops(server).count("plugin.attach") == 1


@pytest.mark.parametrize("failure", ["TRYAGAIN", "hang up"])
def test_each_request_of_a_pipeline_is_judged_by_its_own_error(
    failure: str, server: FakeServer, cluster: ClusterClient
) -> None:
    # The roll back was answered, and the other one wasn't.
    server.failures.extend(["ok", failure])
    assert cluster.pipeline([BACK, WRITE]) == [{}, {}]
    assert _ops(server) == ["plugin.attach", "set", "set"]

    server.failures.append(failure)
    with pytest.raises((ClientError, OSError)):
        cluster.pipeline([BACK, WRITE])
    assert _ops(server).count("plugin.attach") == 1

    if failure == "hang up":
        # Lost along with an earlier one: it may have been sent.
        server.failures.append(failure)
        with pytest.raises(OSError):
            cluster.pipeline([WRITE, BACK])
        assert _ops(server) == ["set", "set"]


def test_nothing_in_a_pipeline_that_changes_plugins_is_repeated(
    server: FakeServer, cluster: ClusterClient
) -> None:
    attach = Request("plugin.attach", opts={"pattern": "a.*", "name": "x"})
    # Attaching again would undo the roll back.
    server.failures.extend(["TRYAGAIN", "ok", "TRYAGAIN"])
    with pytest.raises(ClientError, match="TRYAGAIN"):
        cluster.pipeline([attach, BACK, WRITE])
    assert _ops(server) == ["plugin.attach", "plugin.attach", "set", "set"]

    for op in ("plugin.attach", "plugin.detach", "plugin.prune"):
        change = Request(op, opts=attach.opts)
        server.failures.extend(["ok", "TRYAGAIN", "TRYAGAIN"])
        assert len(cluster.pipeline([change, WRITE])) == 2
        assert _ops(server) == [op, "set", "set", "set"]

        # The answer to the first one is lost.
        server.failures.extend(["ignore", "hang up"])
        with pytest.raises(OSError):
            cluster.pipeline([change, WRITE])
        assert _ops(server) == [op, "set", "set"]


def test_everything_for_plugins_in_a_pipeline_goes_to_one_node_in_its_order(
    server: FakeServer, cluster: ClusterClient
) -> None:
    nodes = [server, FakeServer(), FakeServer()]
    for node in nodes:
        node.nodes = nodes
    try:
        cluster.refresh()
        names = ["put", "attach", "list", "attach", "detach", "prune"]
        ops = [f"plugin.{name}" for name in names]
        for i in range(10):
            cluster.pipeline([r for op in ops for r in (Request(op), Request("get", f"k{i}"))])
            seen = [[op for op in _ops(node) if op.startswith("plugin.")] for node in nodes]
            assert [each for each in seen if each] == [ops]
    finally:
        cluster.close()
        for node in nodes[1:]:
            node.close()


def test_the_rest_of_a_long_pipeline_is_sent_after_a_plugin_change_that_has_failed(
    server: FakeServer, cluster: ClusterClient
) -> None:
    server.failures.append("TRYAGAIN")
    with pytest.raises(ClientError, match="TRYAGAIN"):
        cluster.pipeline([Request("plugin.prune")] + [Request("ping")] * 16_383 + [WRITE])
    ops = _ops(server)
    assert (ops.count("plugin.prune"), ops.count("set")) == (1, 1)


@pytest.mark.parametrize("sent", [True, False])
@pytest.mark.parametrize(
    "action",
    [lambda c: c.get("a"), lambda c: c.set("a", 1), lambda c: c.pipeline([WRITE])],
)
def test_not_sent_is_not_claimed_after_an_attempt_that_was(
    action: Any,
    sent: bool,
    server: FakeServer,
    cluster: ClusterClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    get = cluster._peers.get
    attempts = 0

    def get_once(node: Any) -> Client:
        nonlocal attempts
        attempts += 1
        if sent and attempts == 1:
            return get(node)
        cluster.close()
        raise NotSentError("dropped")

    monkeypatch.setattr(cluster._peers, "get", get_once)
    if sent:
        server.failures.append("TRYAGAIN")
    with pytest.raises(OSError, match="dropped") as raised:
        action(cluster)
    assert isinstance(raised.value, NotSentError) != sent
    assert len(server.seen) == sent


def test_not_sent_is_not_claimed_for_a_pipeline_of_which_a_portion_was(
    server: FakeServer, client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    send = client._pipeline_batch

    def send_and_close(chunk: list[Request]) -> list[Any]:
        outcomes = send(chunk)
        client.close()
        return outcomes

    monkeypatch.setattr(client, "_pipeline_batch", send_and_close)
    pings = [Request("ping")] * 16_385
    with pytest.raises(OSError) as raised:
        client.pipeline(pings)
    assert not isinstance(raised.value, NotSentError)
    assert len(server.seen) == 16_384
    with pytest.raises(NotSentError):
        client.pipeline(pings)


def test_a_roll_back_is_repeated_if_an_earlier_portion_kept_it_from_being_sent(
    server: FakeServer, cluster: ClusterClient
) -> None:
    server.failures.append("TRYAGAIN")
    assert len(cluster.pipeline([Request("ping")] * 16_384 + [BACK])) == 16_385
    assert _ops(server).count("plugin.attach") == 1


def test_a_closed_cluster_client_does_not_connect_again(
    server: FakeServer, cluster: ClusterClient
) -> None:
    actions: list[Any] = [
        lambda: cluster.get("a"),
        lambda: cluster.set("a", 1),
        lambda: cluster.pipeline([WRITE]),
    ]
    server.failures.extend(["ignore"] * 3)
    with ThreadPoolExecutor(3) as pool:
        waiting = [pool.submit(action) for action in actions]
        while len(server.seen) < 3:
            time.sleep(0.005)
        connections = server.connections
        cluster.close()
        for future in waiting:
            assert isinstance(future.exception(timeout=5.0), OSError)
    actions += [lambda: cluster.with_identity("ann").get("a"), cluster.refresh]
    for action in actions:
        with pytest.raises(NotSentError):
            action()
    time.sleep(0.05)
    assert server.connections == connections
    assert len(server.seen) == 3
