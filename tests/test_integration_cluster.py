from __future__ import annotations

import datetime
import os
import shutil
import socket
import subprocess
import tempfile
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path

import pytest

from tremula import Client, ClusterClient, Request, tremula_field

DEFAULT_BIN = str(Path(__file__).resolve().parents[2] / "tremula" / "bin" / "tremula")
TREMULA_BIN = os.environ.get("TREMULA_BIN", DEFAULT_BIN)

pytestmark = pytest.mark.skipif(
    not Path(TREMULA_BIN).is_file() or not os.access(TREMULA_BIN, os.X_OK),
    reason=f"Tremula server binary not available at {TREMULA_BIN}",
)


def _free_ports(count: int) -> list[int]:
    sockets = []
    ports = []
    try:
        for _ in range(count):
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.bind(("127.0.0.1", 0))
            sockets.append(s)
            ports.append(int(s.getsockname()[1]))
    finally:
        for s in sockets:
            s.close()
    return ports


def _stop_proc(proc: subprocess.Popen[bytes]) -> None:
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=5.0)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5.0)


def _is_ready(port: int, size: int) -> bool:
    try:
        with Client("127.0.0.1", port, connect_timeout=0.5) as c:
            topo = c.cluster_topology()
            nodes = topo.get("nodes", {})
            slots = topo.get("slots", [])
            active = [n for n in nodes.values() if not n.get("suspended", False)]
            return (
                len(active) == size
                and len(slots) == 256
                and all(s.get("primary") is not None for s in slots)
            )
    except Exception:
        return False


def _wait_cluster_ready(ports: list[int], timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        # Each of them, because some hear of a change a little later.
        if all(_is_ready(port, len(ports)) for port in ports):
            return
        time.sleep(0.1)
    raise RuntimeError("3-node Tremula cluster did not converge in time")


@pytest.fixture
def three_node_cluster() -> Iterator[tuple[list[int], list[subprocess.Popen[bytes]]]]:
    tmpdir = tempfile.mkdtemp(prefix="tremula-py-cluster-")
    store_dir = Path(tmpdir) / "store"
    store_dir.mkdir()
    ports = _free_ports(3)
    procs: list[subprocess.Popen[bytes]] = []
    try:
        for idx, port in enumerate(ports):
            proc = subprocess.Popen(
                [
                    TREMULA_BIN,
                    f"--port={port}",
                    f"--node-name=node-{idx + 1}",
                    f"--store=file://{store_dir}",
                    "--no-journal",
                    "--workers=2",
                    "--shard-depth=sessions=2",
                    "--allow-unauthenticated",
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            procs.append(proc)
        _wait_cluster_ready(ports)
        yield ports, procs
    finally:
        for p in procs:
            _stop_proc(p)
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_cluster_topology_routing_writes_pipeline_and_failover(
    three_node_cluster: tuple[list[int], list[subprocess.Popen[bytes]]],
) -> None:
    ports, procs = three_node_cluster
    seeds = [("127.0.0.1", p) for p in ports]

    with ClusterClient(seeds, write_timeout=15.0) as cluster:
        # 1. Topology discovery & shard-depth routing
        assert cluster.epoch >= 1
        assert len(cluster.nodes) == 3
        assert cluster.router.slot_count == 256
        assert cluster.router.rules == {"sessions": 2}
        assert cluster.router.route("sessions.s1.user").slot == 140
        assert cluster.router.route("sessions.s2.user").slot == 165

        # 2. Durable & replicated writes + read-your-writes
        assert (
            cluster.set("sessions.s1.user", "ada", consistency="durable") is True
        )
        assert (
            cluster.set("sessions.s2.user", "grace", consistency="replicated")
            is True
        )
        assert cluster.get("sessions.s1.user") == "ada"
        assert cluster.get("sessions.s2.user") == "grace"
        assert cluster.get("sessions.s1.user", consistency="primary") == "ada"
        assert cluster.incr("sessions.s1.visits", 2, consistency="durable") == 2
        assert cluster.get("sessions.s1.visits") == 2

        # 3. Multi-slot pipeline spanning multiple nodes
        pipe_writes = cluster.pipeline(
            [
                Request("set", f"sessions.u{i}.val", i, {"consistency": "durable"})
                for i in range(20)
            ]
        )
        assert pipe_writes == [True] * 20

        pipe_reads = cluster.pipeline(
            [Request("get", f"sessions.u{i}.val") for i in range(20)]
        )
        assert pipe_reads == list(range(20))

        # 4. Kill 1 node (specifically the primary of sessions.s1 slot 140!)
        topo = cluster.cluster_topology()
        primary_id = topo["slots"][140]["primary"]
        primary_port = topo["nodes"][primary_id]["port"]
        kill_idx = ports.index(primary_port)

        procs[kill_idx].kill()
        procs[kill_idx].wait(timeout=5.0)

        # Idempotent write retry + read failover after primary death
        assert cluster.incr("sessions.s1.visits", 3, consistency="durable") == 5
        assert cluster.get("sessions.s1.visits") == 5
        assert cluster.get("sessions.s1.user") == "ada"
        assert cluster.get("sessions.s2.user") == "grace"

        # Multi-slot pipeline continues working with 2 surviving nodes
        after_failover = cluster.pipeline(
            [
                Request("set", "sessions.failover.ok", True, {"consistency": "durable"}),
                Request("get", "sessions.failover.ok"),
                Request("get", "sessions.u19.val"),
            ]
        )
        assert after_failover == [True, True, 19]

        # 5. Object mapping on ClusterClient (store Session, surgical incr, get_as)
        class ClusterRole(Enum):
            ADMIN = "admin"
            MEMBER = "member"

        @dataclass
        class ClusterSession:
            user_id: str = tremula_field(name="userId")
            role: ClusterRole = ClusterRole.MEMBER
            views: int = 0
            tags: set[str] = field(default_factory=set)
            created_at: datetime.datetime = field(
                default_factory=lambda: datetime.datetime(
                    2026, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc
                )
            )
            secret: bytes = b""

        ts = datetime.datetime(2026, 7, 1, 9, 0, 0, tzinfo=datetime.timezone.utc)
        sess = ClusterSession(
            user_id="ada",
            role=ClusterRole.ADMIN,
            views=2,
            tags={"cluster", "typed"},
            created_at=ts,
            secret=b"\x01\x02\x03",
        )
        assert cluster.set_model("sessions.m1", sess, consistency="durable") is True
        assert cluster.incr("sessions.m1.views", 3, consistency="durable") == 5

        hydrated = cluster.get_as("sessions.m1", ClusterSession)
        assert hydrated is not None
        assert hydrated.user_id == "ada"
        assert hydrated.role is ClusterRole.ADMIN
        assert hydrated.views == 5
        assert hydrated.tags == {"cluster", "typed"}
        assert hydrated.created_at == ts
        assert hydrated.secret == b"\x01\x02\x03"
        assert cluster.get_as("sessions.does_not_exist", ClusterSession) is None
