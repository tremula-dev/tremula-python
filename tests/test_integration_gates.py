from __future__ import annotations

import os
import re
import shutil
import socket
import subprocess
import tempfile
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, Union

import pytest

from tremula import Client, ClientError, ClusterClient, Request

# No default as in the other tests, because an older server doesn't have any of this.
TREMULA_BIN = os.environ.get("TREMULA_BIN", "")
# Both are from `spec/objects` of the server, where their source is.
FIXTURES = Path(__file__).parent / "fixtures"
SECRET = {"state": "new", "owner": "ann", "secret": 7}

App = Union[Client, ClusterClient]

pytestmark = pytest.mark.skipif(
    not TREMULA_BIN or not os.access(TREMULA_BIN, os.X_OK),
    reason="TREMULA_BIN is not set",
)


def _free_ports(count: int) -> list[int]:
    sockets = [socket.create_server(("127.0.0.1", 0)) for _ in range(count)]
    ports = [int(s.getsockname()[1]) for s in sockets]
    for s in sockets:
        s.close()
    return ports


def _is_ready(port: int, size: int) -> bool:
    try:
        with Client("127.0.0.1", port, connect_timeout=0.5) as client:
            topology = client.cluster_topology()
            return len(topology["nodes"]) == size and all(
                slot["primary"] is not None for slot in topology["slots"]
            )
    except (OSError, ClientError):
        return False


@pytest.fixture(scope="module", params=[1, 3], ids=["single", "cluster"])
def nodes(request: pytest.FixtureRequest) -> Iterator[list[int]]:
    directory = tempfile.mkdtemp(prefix="tremula-py-gates-")
    ports = _free_ports(request.param)
    procs: list[subprocess.Popen[bytes]] = []
    try:
        for i, port in enumerate(ports):
            procs.append(
                subprocess.Popen(
                    [
                        TREMULA_BIN,
                        "--host=127.0.0.1",
                        f"--port={port}",
                        f"--node-name=node{i + 1}",
                        f"--store=file://{directory}/store",
                        "--no-journal",
                        "--workers=2",
                        "--slots=16",
                        "--failover-timeout=500",
                        "--shard-depth=orders=2",
                        "--shard-depth=probe=2",
                        "--allow-unauthenticated",
                    ],
                    cwd=directory,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
            )
        deadline = time.monotonic() + 20.0
        while not all(_is_ready(port, len(ports)) for port in ports):
            assert time.monotonic() < deadline, "The nodes did not become ready"
            time.sleep(0.1)
        yield ports
    finally:
        for proc in procs:
            proc.terminate()
        for proc in procs:
            try:
                proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5.0)
        shutil.rmtree(directory, ignore_errors=True)


@pytest.fixture
def app(nodes: list[int]) -> Iterator[App]:
    """One node is used with a `Client`, several with a `ClusterClient`."""
    client: App
    if len(nodes) == 1:
        client = Client("127.0.0.1", nodes[0])
    else:
        client = ClusterClient([("127.0.0.1", port) for port in nodes], write_timeout=15.0)
    with client:
        client.cluster_upgrade()
        yield client
        for plugin in client.plugin_list()["plugins"]:
            client.plugin_detach(plugin["pattern"], plugin["name"])
        client.flush()


def _put(app: App, name: str) -> str:
    return app.plugin_put((FIXTURES / name).read_bytes())


def _attach_rules(app: App) -> None:
    app.plugin_attach(
        "orders.*", "rules", _put(app, "gatekeeper.wasm"), app.plugin_put(b"rules")
    )


def _fails(code: str, action: Callable[..., Any], *args: Any, **kwargs: Any) -> ClientError:
    with pytest.raises(ClientError) as info:
        action(*args, **kwargs)
    assert info.value.code == code, str(info.value)
    assert info.value.detail
    return info.value


def test_attach_report_roll_back_detach_and_prune(app: App) -> None:
    app.set("orders.bad", {"state": "unknown"})
    app.plugin_prune()
    component, settings = _put(app, "gatekeeper.wasm"), app.plugin_put(b"rules")
    assert re.fullmatch("[0-9a-f]{64}", component)

    _fails("BADPLUGIN", app.plugin_attach, "orders.*", "rules")
    result = app.plugin_attach("orders.*", "rules", component, settings, report=True)
    assert result["changed"] is True
    assert result["unconfirmed"] == []

    def modes() -> list[tuple[str, str]]:
        return [(p["name"], p["mode"]) for p in app.plugin_list()["plugins"]]

    assert modes() == [("rules", "report")]
    checked = app.gate_check()
    assert (checked["checked"], checked["failed"]) == (1, 0)
    # It only counts.
    app.set("orders.bad.note", "x")

    names = app.plugin_put(b"name")
    error = _fails(
        "INVALIDDATA", app.plugin_attach, "orders.*", "rules", settings=names, report=False
    )
    assert "orders.bad" in error.message
    forced = app.plugin_attach("orders.*", "rules", settings=names, report=False, force=True)
    assert forced["before"]["refused"] == 1
    found = app.gate_check("orders", 1)
    assert found["refused"] == 1
    assert found["problems"][0]["path"] == "orders.bad"
    _fails("REFUSED", app.set, "orders.bad.note", "y")

    assert app.plugin_roll_back("orders.*", "rules")["changed"] is True
    assert modes() == [("rules", "report")]
    assert app.plugin_detach("orders.*", "rules")["unconfirmed"] == []
    assert modes() == []
    assert sorted(app.plugin_prune()) == sorted([component, settings, names])
    assert app.plugin_prune() == []


def test_methods(app: App) -> None:
    _fails("NOCLASS", app.call_method, "probe.p1.incr")
    app.plugin_attach("probe.*", "probe", _put(app, "probe.wasm"))
    for i in range(6):
        path = f"probe.p{i}"
        assert app.call_method(f"{path}.incr") == 1
        assert app.call_method(f"{path}.incr", consistency="eventual") == 2
        assert app.call_method(f"{path}.echo", {"a": [1, "x"]}) == {"a": [1, "x"]}
        assert app.call_method(f"{path}.who") is None
        assert app.with_identity("ann").call_method(f"{path}.who") == "ann"
        assert app.get(f"{path}.number", consistency="primary") == 2
    error = _fails("REFUSED", app.call_method, "probe.p1.change_and_refuse")
    assert str(error).startswith("REFUSED no: on purpose")

    for identity in (0, "", False, {"id": 1, "roles": ["a"]}):
        assert app.with_identity(identity).call_method("probe.p1.who") == identity


def test_a_gate_decides_by_the_identity(app: App) -> None:
    _attach_rules(app)
    ann, bob = app.with_identity("ann"), app.with_identity("bob")
    for i in range(6):
        order = f"orders.o{i}"
        app.set(order, SECRET)
        ann.set(f"{order}.note", "hers")
        app.set(f"{order}.note", "ours")
        read = Request("get", f"{order}.x", None, {"consistency": "primary"})
        for allowed in (app, ann):
            assert allowed.get(f"{order}.secret", consistency="primary") == 7
            allowed.batch([Request("set", f"{order}.x", 1)])
            assert allowed.pipeline([read]) == [1]

        write = Request("set", f"{order}.x", 2)
        _fails("DENIED", bob.get, f"{order}.secret", consistency="primary")
        _fails("DENIED", bob.get, order, consistency="primary")
        _fails("DENIED", bob.get_as, order, dict, consistency="primary")
        _fails("DENIED", bob.set, f"{order}.x", 2)
        _fails("DENIED", bob.call, write)
        _fails("DENIED", bob.call, "set", f"{order}.x", 2, {"identity": "ann"})
        _fails("DENIED", bob.batch, [write])
        _fails("DENIED", bob.pipeline, [Request("ping"), write])
        assert bob.get(f"{order}.x", consistency="primary") == 1
    # One pipeline for several slots.
    _fails("DENIED", bob.pipeline, [Request("set", f"orders.o{i}.x", 3) for i in range(6)])
    assert [app.get(f"orders.o{i}.x", consistency="primary") for i in range(6)] == [1] * 6

    _fails("REFUSED", app.set, "orders.o1.state", "sent")
    _fails("NOPERM", bob.plugin_list)
    assert bob.hello()["server"] == "tremula"


def test_subscriptions_show_only_what_is_allowed(app: App, nodes: list[int]) -> None:
    _attach_rules(app)
    for i in (1, 2):
        app.set(f"orders.o{i}", {**SECRET, "x": 1})
    with Client("127.0.0.1", nodes[0]) as client:
        bob = client.with_identity("bob")
        handle = bob.prepare_path("orders.o1.secret")
        assert client.get(handle, consistency="primary") == 7
        _fails("DENIED", bob.get, handle, consistency="primary")
        _fails("DENIED", bob.live_query, "orders.o1.secret")

        bob.send_no_reply("set", "orders.o1.x", 9)
        assert client.get("orders.o1.x", consistency="primary") == 1

        his, everything = bob.watch("orders"), client.watch("orders")
        query = bob.live_query("orders.o2.x")
        assert query.receive(timeout=5.0)["event"] == "initial"
        client.set("orders.o1.secret", 8)
        client.set("orders.o2.x", 5)
        assert everything.receive(timeout=5.0)["path"] == "orders.o1.secret"
        assert everything.receive(timeout=5.0)["path"] == "orders.o2.x"
        assert his.receive(timeout=5.0)["path"] == "orders.o2.x"
        assert query.receive(timeout=5.0)["value"] == 5
        assert bob.unsubscribe(his) is True
        assert client.unsubscribe(query) is True
        assert client.unsubscribe(everything) is True
