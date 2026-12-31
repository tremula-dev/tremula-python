from __future__ import annotations

import queue
import random
import secrets
import ssl
import threading
import time
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any

from .client import (
    Client,
    _AuthMixin,
    _build_request,
    _coerce_request,
    _deciding_error,
    _Failure,
    _Identity,
    _maybe_sent,
    _OperationsMixin,
)
from .errors import ClientError, NotSentError, TremulaError
from .frame import Request
from .router import ShardRouter

WRITE_OPS: frozenset[str] = frozenset(
    {
        "set",
        "merge",
        "incr",
        "decr",
        "incr_float",
        "toggle",
        "lease.acquire",
        "lease.renew",
        "lease.release",
        "list.push",
        "list.pop",
        "set.add",
        "set.rem",
        "stream.add",
        "stream.trim",
        "stream.group.create",
        "stream.group.read",
        "stream.group.ack",
        "zset.add",
        "zset.rem",
        "zset.incr",
        "zset.pop_min",
        "zset.pop_max",
        "bloom.add",
        "hll.add",
        "hll.merge",
        "ts.add",
        "bit.set",
        "bit.op",
        "call",
        "batch",
        "flush",
        "del",
        "expire",
        "persist",
        "touch",
    }
)


# In a pipeline, these must not be repeated once they may have been sent: after an attach and a
# roll back, a repeated attach would undo the roll back.
_PLUGIN_CHANGES = frozenset({"plugin.attach", "plugin.detach", "plugin.prune"})


def _is_roll_back(request: Request) -> bool:
    """Whether a request goes back to the former version of a plugin.

    Doing that twice leads back, and there is no ``write_id`` for it, so it must not be repeated
    once it may have been sent.
    """
    former = request.opts.get("former") if request.opts else None
    return request.op == "plugin.attach" and former is not None and former is not False


def _is_unsent(error: BaseException) -> bool:
    """Whether a request with this error certainly hasn't reached a node."""
    return isinstance(error, NotSentError) or getattr(error, "_tremula_unsent", False)


def _clock_ms() -> float:
    return time.monotonic() * 1000.0


@dataclass(slots=True)
class _Attempt:
    """What became of an attempt to send a pipeline."""

    failed: list[int] = field(default_factory=list)
    """Those that have to be sent again after ``temporary``."""
    temporary: BaseException | None = None
    final: BaseException | None = None
    plugin_error: BaseException | None = None
    """Of a plugin change, which is final too, but doesn't keep the others from going on."""
    sent: bool = False
    """Whether any of it may have been sent."""


@dataclass(frozen=True, slots=True)
class WriteId:
    """Identifies a write so retries across node failures are applied at most once."""

    session: str
    number: int
    oldest: int

    def to_value(self) -> list[Any]:
        return [self.session, self.number, self.oldest]

    def attach(self, request: Request) -> Request:
        opts = dict(request.opts) if request.opts is not None else {}
        opts["write_id"] = self.to_value()
        return Request(
            op=request.op,
            path=request.path,
            value=request.value,
            opts=opts,
        )


class WriteIds:
    """Monotonic write-id generator tracking the oldest unanswered write number."""

    def __init__(self, session: str | None = None) -> None:
        self.session = session if session is not None else secrets.token_hex(8)
        self._lock = threading.Lock()
        self._number = 0
        self._unanswered: dict[int, None] = {}

    def take(self) -> WriteId:
        with self._lock:
            self._number += 1
            num = self._number
            self._unanswered[num] = None
            oldest = next(iter(self._unanswered))
            return WriteId(self.session, num, oldest)

    def answered(self, write_id: WriteId) -> None:
        with self._lock:
            self._unanswered.pop(write_id.number, None)


@dataclass(frozen=True, slots=True)
class NodeInfo:
    id: str
    name: str
    host: str
    port: int
    leaving: bool = False
    suspended: bool = False
    since: int = 0
    journal: bool = False
    version: str = ""
    formats: tuple[int, int] = (1, 1)
    tls_name: str | None = None

    @classmethod
    def from_value(cls, node_id: str, data: dict[str, Any]) -> NodeInfo:
        raw_formats = data.get("formats", [1, 1])
        formats = (int(raw_formats[0]), int(raw_formats[1]))
        return cls(
            id=node_id,
            name=str(data.get("name", node_id)),
            host=str(data["host"]),
            port=int(data["port"]),
            leaving=bool(data.get("leaving", False)),
            suspended=bool(data.get("suspended", False)),
            since=int(data.get("since", 0)),
            journal=bool(data.get("journal", False)),
            version=str(data.get("version", "")),
            formats=formats,
            tls_name=data.get("tls_name"),
        )


@dataclass(frozen=True, slots=True)
class _Placement:
    primary: str | None
    copies: list[str]


class _TopologySnapshot:
    __slots__ = ("epoch", "router", "nodes", "node_list", "slots", "written")

    def __init__(
        self,
        epoch: int,
        router: ShardRouter,
        nodes: dict[str, NodeInfo],
        slots: list[_Placement],
        written: list[float] | None = None,
    ) -> None:
        self.epoch = epoch
        self.router = router
        self.nodes = nodes
        self.node_list = list(nodes.values())
        self.slots = slots
        self.written = (
            written if written is not None else [-1e18] * len(slots)
        )

    def mark_written(self, slot: int, now_ms: float) -> None:
        if 0 <= slot < len(self.written):
            self.written[slot] = now_ms

    def last_written(self, slot: int) -> float:
        if 0 <= slot < len(self.written):
            return self.written[slot]
        return -1e18


class _PeerEntry:
    __slots__ = ("lock", "client")

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.client: Client | None = None


class _PeerPool:
    """Maintains one persistent multiplexed Client connection per cluster node."""

    def __init__(
        self,
        *,
        token: str | None = None,
        tls: bool | ssl.SSLContext = False,
        tls_ca: str | None = None,
        connect_timeout: float = 2.0,
    ) -> None:
        self._token = token
        self._tls = tls
        self._tls_ca = tls_ca
        self._connect_timeout = connect_timeout
        self._lock = threading.Lock()
        self._peers: dict[str, _PeerEntry] = {}
        self._closed = False

    def _entry(self, node_id: str) -> _PeerEntry:
        with self._lock:
            if self._closed:
                raise NotSentError("ClusterClient is closed")
            entry = self._peers.get(node_id)
            if entry is None:
                entry = _PeerEntry()
                self._peers[node_id] = entry
            return entry

    def get(self, node: NodeInfo) -> Client:
        entry = self._entry(node.id)
        client = entry.client
        if client is not None and not client.closed:
            return client
        with entry.lock:
            if entry.client is not None and not entry.client.closed:
                return entry.client
            client = Client(
                node.host,
                node.port,
                token=self._token,
                tls=self._tls,
                tls_ca=self._tls_ca,
                tls_name=node.tls_name,
                connect_timeout=self._connect_timeout,
            )
            with self._lock:
                dropped = self._peers.get(node.id) is not entry
            if dropped:
                client.close()
                raise NotSentError(f"The connection to node {node.id} was dropped")
            entry.client = client
            return client

    def drop(self, node_id: str) -> None:
        with self._lock:
            entry = self._peers.pop(node_id, None)
        if entry is None:
            return
        with entry.lock:
            client = entry.client
            entry.client = None
        if client is not None:
            client.close()

    def keep_only(self, active_ids: Iterable[str]) -> None:
        active = set(active_ids)
        with self._lock:
            gone = [nid for nid in self._peers if nid not in active]
        for nid in gone:
            self.drop(nid)

    def close_all(self) -> None:
        """Close all connections, for good."""
        with self._lock:
            self._closed = True
        self.keep_only(())


def _iter_request_paths(request: Request) -> Iterable[str]:
    if isinstance(request.path, str):
        yield request.path
    if request.opts:
        sources = request.opts.get("sources")
        if isinstance(sources, list):
            for src in sources:
                if isinstance(src, str):
                    yield src
    if request.op == "batch":
        if request.opts:
            guards = request.opts.get("guards")
            if isinstance(guards, list):
                for guard in guards:
                    if isinstance(guard, dict):
                        gp = guard.get("path")
                        if isinstance(gp, str):
                            yield gp
        if isinstance(request.value, list):
            for raw_op in request.value:
                if isinstance(raw_op, Request):
                    yield from _iter_request_paths(raw_op)
                elif isinstance(raw_op, (list, tuple)) and len(raw_op) >= 2:
                    if isinstance(raw_op[1], str):
                        yield raw_op[1]
                    if len(raw_op) >= 4 and isinstance(raw_op[3], dict):
                        sources = raw_op[3].get("sources")
                        if isinstance(sources, list):
                            for src in sources:
                                if isinstance(src, str):
                                    yield src


class ClusterClient(_AuthMixin):
    """Topology-aware Tremula cluster client.

    Routes writes to slot primaries, eventual reads to in-sync replicas or primaries,
    enforces 1500ms read-your-writes stickiness per slot, attaches per-slot idempotent
    `write_id`s to mutating operations, and retries across `TRYAGAIN` and socket failures
    after refreshing cluster topology.
    """

    READ_YOUR_WRITES_MS = 1500.0
    ATTEMPTS = 8
    AVOID_MS = 1000.0
    HEDGE_S = 0.025
    PATIENCE_MS = 30.0
    WATCH_MS = 10.0
    MAX_REFRESH_BACKOFF_MS = 1000.0

    def __init__(
        self,
        seeds: Sequence[tuple[str, int]],
        *,
        token: str | None = None,
        tls: bool | ssl.SSLContext = False,
        tls_ca: str | None = None,
        write_timeout: float | None = None,
        connect_timeout: float = 2.0,
    ) -> None:
        if not seeds:
            raise ValueError("ClusterClient requires at least one seed address")
        self._seeds: list[tuple[str, int]] = [(h, int(p)) for h, p in seeds]
        self._write_timeout = write_timeout
        self._run = secrets.token_hex(8)
        self._lock = threading.Lock()
        self._snapshot = _TopologySnapshot(0, ShardRouter(1), {}, [])
        self._failed: dict[str, float] = {}
        self._slot_write_ids: dict[int | None, WriteIds] = {
            None: WriteIds(f"{self._run}.all")
        }
        self._peers = _PeerPool(
            token=token,
            tls=tls,
            tls_ca=tls_ca,
            connect_timeout=connect_timeout,
        )
        self._refreshing: threading.Event | None = None
        self._closed = False

        # In-flight request tracking for proactive failover detection
        self._flight_lock = threading.Lock()
        self._outstanding: dict[int, float] = {}
        self._next_flight_id = 0
        self._watching = False

        self.refresh()

    def __enter__(self) -> ClusterClient:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def with_identity(self, identity: Any) -> IdentifiedClusterClient:
        """See ``Client.with_identity``."""
        return IdentifiedClusterClient(self, identity)

    @property
    def epoch(self) -> int:
        return self._snapshot.epoch

    @property
    def router(self) -> ShardRouter:
        return self._snapshot.router

    @property
    def nodes(self) -> list[NodeInfo]:
        return list(self._snapshot.node_list)

    @property
    def closed(self) -> bool:
        return self._closed

    def close(self) -> None:
        self._closed = True
        self._peers.close_all()

    def refresh(self) -> None:
        """Fetch and apply the latest `cluster.topology` from any reachable node."""
        snap = self._snapshot
        now = _clock_ms()
        known = list(snap.node_list)
        random.shuffle(known)
        good = [n for n in known if not self._avoid(n.id, now)]
        bad = [n for n in known if self._avoid(n.id, now)]
        candidates: list[NodeInfo] = good + bad
        for host, port in self._seeds:
            candidates.append(NodeInfo(f"seed {host}:{port}", host, host, port))

        replies: queue.Queue[Any] = queue.Queue()
        waiting = 0
        last_error: BaseException | None = None

        while candidates or waiting > 0:
            if candidates:
                node = candidates.pop(0)
                waiting += 1
                threading.Thread(
                    target=self._ask_topology,
                    args=(node, replies),
                    name="tremula-topo",
                    daemon=True,
                ).start()

            wait_s = 5.0 if not candidates else self.HEDGE_S
            try:
                reply = replies.get(timeout=wait_s)
            except queue.Empty:
                if not candidates:
                    break
                continue

            waiting -= 1
            if isinstance(reply, dict):
                self._apply_topology(reply)
                return
            if isinstance(reply, BaseException):
                last_error = reply

        if last_error is not None:
            raise last_error
        raise TremulaError("Unable to reach any cluster node")

    def _ask_topology(self, node: NodeInfo, replies: queue.Queue[Any]) -> None:
        try:
            client = self._peers.get(node)
            topo = client.call_request(Request("cluster.topology"), timeout=5.0)
            replies.put(topo)
        except BaseException as exc:
            replies.put(exc)

    def _refresh_together(self) -> None:
        with self._lock:
            if self._refreshing is not None:
                ev = self._refreshing
                mine = False
            else:
                ev = threading.Event()
                self._refreshing = ev
                mine = True

        if not mine:
            ev.wait()
            return

        try:
            self.refresh()
        except (OSError, TremulaError):
            pass
        finally:
            with self._lock:
                self._refreshing = None
            ev.set()

    def _apply_topology(self, topology: dict[str, Any]) -> None:
        rules = {str(k): int(v) for k, v in topology.get("rules", {}).items()}
        router = ShardRouter(
            slot_count=int(topology["slot_count"]),
            default_depth=int(topology["default_depth"]),
            rules=rules,
        )
        nodes: dict[str, NodeInfo] = {}
        for node_id, raw in topology.get("nodes", {}).items():
            info = NodeInfo.from_value(str(node_id), raw)
            if not info.suspended:
                nodes[info.id] = info

        slots: list[_Placement] = []
        for raw_slot in topology.get("slots", []):
            primary = raw_slot.get("primary")
            copies = [str(nid) for nid in raw_slot.get("in_sync", [])]
            if primary is not None:
                copies.append(str(primary))
            copies = [nid for nid in copies if nid in nodes]
            slots.append(_Placement(primary=primary, copies=copies))

        epoch = int(topology["epoch"])
        with self._lock:
            cur = self._snapshot
            if epoch < cur.epoch or not nodes:
                return
            written = cur.written if len(cur.written) == len(slots) else None
            self._failed = {
                nid: ts for nid, ts in self._failed.items() if nid in nodes
            }
            self._snapshot = _TopologySnapshot(epoch, router, nodes, slots, written)
        self._peers.keep_only(nodes.keys())

    def _avoid(self, node_id: str, now_ms: float) -> bool:
        failed_at = self._failed.get(node_id)
        if failed_at is None:
            return False
        return (now_ms - failed_at) < self.AVOID_MS

    def _record_failure(self, node_id: str) -> None:
        with self._lock:
            self._failed[node_id] = _clock_ms()

    def _ensure_watcher(self) -> None:
        with self._flight_lock:
            if self._watching or self._closed:
                return
            self._watching = True
        threading.Thread(
            target=self._watch_outstanding,
            name="tremula-cluster-watcher",
            daemon=True,
        ).start()

    def _watch_outstanding(self) -> None:
        idle = 0
        backoff = self.WATCH_MS
        last_refresh = 0.0
        while True:
            time.sleep(self.WATCH_MS / 1000.0)
            if self._closed:
                with self._flight_lock:
                    self._watching = False
                return
            now = _clock_ms()
            with self._flight_lock:
                if not self._outstanding:
                    idle += 1
                    if idle > 50:
                        self._watching = False
                        return
                    backoff = self.WATCH_MS
                    continue
                idle = 0
                oldest_since = min(self._outstanding.values())

            if now - oldest_since > self.PATIENCE_MS:
                if now - last_refresh >= backoff:
                    last_refresh = now
                    self._refresh_together()
                    backoff = min(backoff * 2.0, self.MAX_REFRESH_BACKOFF_MS)
            else:
                backoff = self.WATCH_MS

    def _send_to(self, node: NodeInfo, fn: Any) -> Any:
        now = _clock_ms()
        with self._flight_lock:
            self._next_flight_id += 1
            fid = self._next_flight_id
            self._outstanding[fid] = now
        self._ensure_watcher()
        try:
            try:
                client = self._peers.get(node)
            except OSError as exc:
                exc._tremula_unsent = True  # type: ignore[attr-defined]
                raise
            return fn(client)
        except OSError:
            self._record_failure(node.id)
            raise
        finally:
            with self._flight_lock:
                self._outstanding.pop(fid, None)

    def _slot_of(self, request: Request, router: ShardRouter) -> int | None:
        if isinstance(request.path, str) and request.op != "batch":
            return router.route(request.path).slot
        for p in _iter_request_paths(request):
            slot = router.route(p).slot
            if slot is not None:
                return slot
        return None

    def _target(
        self,
        snap: _TopologySnapshot,
        request: Request,
        slot: int | None,
        is_write: bool,
    ) -> NodeInfo:
        consistency = request.opts.get("consistency") if request.opts else None
        primary_only = is_write or consistency == "primary"
        now = _clock_ms()

        if slot is not None and 0 <= slot < len(snap.slots):
            placement = snap.slots[slot]
            if (now - snap.last_written(slot)) < self.READ_YOUR_WRITES_MS:
                primary_only = True
            if primary_only:
                node_id = placement.primary
            else:
                node_id = (
                    random.choice(placement.copies)
                    if placement.copies
                    else placement.primary
                )
            if node_id is not None:
                node = snap.nodes.get(node_id)
                if node is not None and not self._avoid(node.id, now):
                    return node

        good = [n for n in snap.node_list if not self._avoid(n.id, now)]
        pool = good if good else snap.node_list
        if not pool:
            raise TremulaError("No reachable cluster nodes in topology")
        return random.choice(pool)

    def _write_ids(self, slot: int | None) -> WriteIds:
        existing = self._slot_write_ids.get(slot)
        if existing is not None:
            return existing
        with self._lock:
            existing = self._slot_write_ids.get(slot)
            if existing is None:
                existing = WriteIds(f"{self._run}.{slot}")
                self._slot_write_ids[slot] = existing
            return existing

    @staticmethod
    def _is_temporary(exc: BaseException) -> bool:
        if isinstance(exc, OSError):
            return True
        return isinstance(exc, ClientError) and exc.code == "TRYAGAIN"

    def _try_elsewhere(self, attempts: int) -> None:
        if attempts > 1:
            max_ms = min(250, 5 << min(attempts, 6))
            time.sleep(random.randint(1, max_ms) / 1000.0)
        self._refresh_together()

    def _repeat_until_done(self, action: Any) -> Any:
        deadline = (
            _clock_ms() + self._write_timeout * 1000.0
            if self._write_timeout is not None
            else None
        )
        attempts = 0
        sent = False
        while True:
            attempts += 1
            try:
                return action()
            except (ClientError, OSError) as exc:
                sent = sent or not _is_unsent(exc)
                if (
                    not self._is_temporary(exc)
                    or self._closed
                    or (deadline is not None and _clock_ms() > deadline)
                ):
                    if sent:
                        raise _maybe_sent(exc)
                    raise
            self._try_elsewhere(attempts)

    def call(
        self,
        op: str | Request,
        path: str | bytes | None = None,
        value: Any = None,
        opts: dict[str, Any] | None = None,
        *,
        params: Sequence[Any] | None = None,
    ) -> Any:
        req = _build_request(op, path, value, opts, params)
        return self.call_request(req)

    def call_request(self, request: Request) -> Any:
        if self._closed:
            raise NotSentError("ClusterClient is closed")
        if request.op in WRITE_OPS:
            return self._write(request)

        attempts = 0
        sent = False
        while True:
            attempts += 1
            try:
                snap = self._snapshot
                slot = self._slot_of(request, snap.router)
                node = self._target(snap, request, slot, False)
                return self._send_to(node, lambda c: c.call_request(request))
            except (ClientError, OSError) as exc:
                sent = sent or not _is_unsent(exc)
                if (
                    not self._is_temporary(exc)
                    or self._closed
                    or attempts >= self.ATTEMPTS
                    or (_is_roll_back(request) and not _is_unsent(exc))
                ):
                    if sent:
                        raise _maybe_sent(exc)
                    raise
            self._try_elsewhere(attempts)

    def _write(self, request: Request) -> Any:
        snap = self._snapshot
        slot = self._slot_of(request, snap.router)
        taken: list[tuple[WriteIds, WriteId]] = []
        if request.opts and "write_id" in request.opts:
            identified = request
        else:
            wids = self._write_ids(slot)
            wid = wids.take()
            taken.append((wids, wid))
            identified = wid.attach(request)

        try:
            def attempt() -> Any:
                cur = self._snapshot
                cur_slot = (
                    slot
                    if cur.router is snap.router
                    else self._slot_of(request, cur.router)
                )
                node = self._target(cur, request, cur_slot, True)
                result = self._send_to(node, lambda c: c.call_request(identified))
                if cur_slot is not None:
                    cur.mark_written(cur_slot, _clock_ms())
                return result

            return self._repeat_until_done(attempt)
        finally:
            for wids, wid in taken:
                wids.answered(wid)

    def pipeline(self, requests: Sequence[Request | Sequence[Any]]) -> list[Any]:
        """Execute requests across cluster nodes in parallel, returning ordered results.

        What changes plugins isn't repeated if it may have been carried out. After an error,
        ``plugin_list`` tells whether it was.
        """
        if self._closed:
            raise NotSentError("ClusterClient is closed")
        coerced = [_coerce_request(r) for r in requests]
        total = len(coerced)
        results: list[Any] = [None] * total
        if total == 0:
            return results

        snap = self._snapshot
        slots = [self._slot_of(req, snap.router) for req in coerced]
        taken: list[tuple[WriteIds, WriteId]] = []
        identified: list[Request] = []
        for req, slot in zip(coerced, slots):
            if req.op not in WRITE_OPS or (req.opts and "write_id" in req.opts):
                identified.append(req)
            else:
                wids = self._write_ids(slot)
                wid = wids.take()
                taken.append((wids, wid))
                identified.append(wid.attach(req))

        remaining = list(range(total))
        failure: BaseException | None = None
        plugin_failure: BaseException | None = None
        sent = False
        try:
            def attempt() -> None:
                nonlocal remaining, plugin_failure, sent
                cur = self._snapshot
                cur_slots = (
                    slots
                    if cur.router is snap.router
                    else [self._slot_of(req, cur.router) for req in coerced]
                )
                outcome = self._run_groups(cur, identified, cur_slots, remaining, results)
                sent = sent or outcome.sent
                # Not raised here, because even TRYAGAIN is final for these, and the others go on.
                plugin_failure = plugin_failure or outcome.plugin_error
                if outcome.final is not None:
                    raise outcome.final
                remaining = outcome.failed
                if outcome.temporary is not None:
                    raise outcome.temporary

            self._repeat_until_done(attempt)
        except Exception as exc:
            failure = exc
        finally:
            for wids, wid in taken:
                wids.answered(wid)

        failure = plugin_failure or failure
        if failure is not None:
            raise _maybe_sent(failure) if sent else failure
        return results

    def _by_target(
        self,
        snap: _TopologySnapshot,
        requests: list[Request],
        slots: list[int | None],
        indices: list[int],
    ) -> dict[NodeInfo, list[int]]:
        written_slots = {
            slots[i] for i in indices if requests[i].op in WRITE_OPS
        }
        # Those for plugins have no slot. Their order matters, so all of them go to one node.
        for_plugins = {i for i in indices if requests[i].op.startswith("plugin.")}
        if for_plugins:
            written_slots.add(None)
        slot_targets: dict[int | None, NodeInfo] = {}
        groups: dict[NodeInfo, list[int]] = {}
        for i in indices:
            slot = None if i in for_plugins else slots[i]
            if slot in written_slots:
                node = slot_targets.get(slot)
                if node is None:
                    node = self._target(snap, requests[i], slot, True)
                    slot_targets[slot] = node
            else:
                node = self._target(snap, requests[i], slot, False)
            groups.setdefault(node, []).append(i)
        return groups

    def _run_group(self, node: NodeInfo, batch: list[Request]) -> list[Any]:
        """What became of each request: its result, or a ``_Failure``."""

        def send(client: Client) -> list[Any]:
            outcomes = client._pipeline_outcomes(batch)
            if isinstance(_deciding_error(outcomes), OSError):
                self._record_failure(node.id)
            return outcomes

        try:
            return self._send_to(node, send)
        except BaseException as exc:
            return [_Failure(exc)] * len(batch)

    def _run_groups(
        self,
        snap: _TopologySnapshot,
        requests: list[Request],
        slots: list[int | None],
        indices: list[int],
        results: list[Any],
    ) -> _Attempt:
        groups = self._by_target(snap, requests, slots, indices)
        result = _Attempt()

        def evaluate(group: list[int], outcomes: list[Any]) -> None:
            others: list[tuple[int, Any]] = []
            refusal: BaseException | None = None
            for idx, outcome in zip(group, outcomes):
                error = outcome.error if isinstance(outcome, _Failure) else None
                sent = error is None or not _is_unsent(error)
                result.sent = result.sent or sent
                if not sent or requests[idx].op not in _PLUGIN_CHANGES:
                    others.append((idx, outcome))
                elif error is not None:
                    refusal = refusal or error
                else:
                    results[idx] = outcome
            result.plugin_error = result.plugin_error or refusal

            missing = group[len(outcomes) :]
            error = _deciding_error([outcome for _, outcome in others])
            if error is None and missing:
                # What has kept them from being sent.
                error = refusal
            if error is not None and self._is_temporary(error):
                # All of them, to keep the order. What was done already is recognised by its
                # `write_id`.
                result.failed.extend(idx for idx, _ in others)
                result.failed.extend(missing)
                result.temporary = error
                return
            result.final = result.final or error
            for idx, outcome in others:
                if not isinstance(outcome, _Failure):
                    results[idx] = outcome

        if len(groups) == 1:
            node, group = next(iter(groups.items()))
            evaluate(group, self._run_group(node, [requests[i] for i in group]))
        else:
            done_q: queue.Queue[tuple[list[int], list[Any]]] = queue.Queue()

            def worker(n: NodeInfo, g: list[int], b: list[Request]) -> None:
                done_q.put((g, self._run_group(n, b)))

            for node, group in groups.items():
                batch = [requests[i] for i in group]
                threading.Thread(
                    target=worker,
                    args=(node, group, batch),
                    name="tremula-pipe",
                    daemon=True,
                ).start()

            for _ in range(len(groups)):
                evaluate(*done_q.get())

        now = _clock_ms()
        for i in indices:
            if requests[i].op in WRITE_OPS:
                slot = slots[i]
                if slot is not None:
                    snap.mark_written(slot, now)

        result.failed.sort()
        return result


class IdentifiedClusterClient(_OperationsMixin):
    """What ``ClusterClient.with_identity`` returns. See ``IdentifiedClient``."""

    def __init__(self, client: ClusterClient, identity: Any) -> None:
        self._client = client
        self._identity = _Identity(identity)

    def call(
        self,
        op: str | Request,
        path: str | bytes | None = None,
        value: Any = None,
        opts: dict[str, Any] | None = None,
        *,
        params: Sequence[Any] | None = None,
    ) -> Any:
        req = _build_request(op, path, value, opts, params)
        return self.call_request(req)

    def call_request(self, request: Request) -> Any:
        return self._client.call_request(self._identity.on(request))

    def pipeline(self, requests: Sequence[Request | Sequence[Any]]) -> list[Any]:
        """See ``ClusterClient.pipeline``."""
        return self._client.pipeline([self._identity.on(r) for r in requests])
