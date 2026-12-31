from __future__ import annotations

import datetime
import socket
import ssl
import threading
from collections.abc import Iterable, Mapping, Sequence
from typing import Any, TypeVar, overload

from . import cbor
from .errors import ClientError, NotSentError, ProtocolError, TremulaError
from .frame import (
    CONNECTION_ID,
    HEADER_SIZE,
    Frame,
    FrameFlags,
    FrameType,
    Request,
    decode_error,
    parse_header,
)
from .mapper import from_value, to_value
from .subscription import Subscription

DEFAULT_PORT = 7420
MAX_PIPELINE_BATCH = 16_384
_WRITE_CHUNK_BYTES = 16_384

_T = TypeVar("_T")


def _build_opts(
    *,
    ttl_ms: int | None = None,
    ttl_s: int | None = None,
    idle_ttl_ms: int | None = None,
    expires_at: datetime.datetime | None = None,
    nx: bool = False,
    xx: bool = False,
    keep_ttl: bool = False,
    if_version: int | None = None,
    consistency: str | None = None,
) -> dict[str, Any] | None:
    opts: dict[str, Any] = {}
    if consistency is not None:
        opts["consistency"] = consistency
    if ttl_ms is not None:
        opts["ttl_ms"] = ttl_ms
    if ttl_s is not None:
        opts["ttl_ms"] = ttl_s * 1000
    if idle_ttl_ms is not None:
        opts["idle_ttl_ms"] = idle_ttl_ms
    if expires_at is not None:
        opts["expires_at"] = expires_at
    if nx:
        opts["nx"] = True
    if xx:
        opts["xx"] = True
    if keep_ttl:
        opts["keep_ttl"] = True
    if if_version is not None:
        opts["if_version"] = if_version
    return opts or None


def _coerce_request(req: Request | Sequence[Any]) -> Request:
    if isinstance(req, Request):
        return req
    if not isinstance(req, (list, tuple)) or len(req) == 0 or len(req) > 4:
        raise TypeError("Pipeline request must be a Request or a 1..4 element sequence")
    op = req[0]
    path = req[1] if len(req) > 1 else None
    value = req[2] if len(req) > 2 else None
    opts = req[3] if len(req) > 3 else None
    return Request(op=op, path=path, value=value, opts=opts)


def _merge_opts(
    base: dict[str, Any] | None, extra: dict[str, Any] | None
) -> dict[str, Any] | None:
    if not base and not extra:
        return None
    out: dict[str, Any] = {}
    if base:
        out.update(base)
    if extra:
        out.update(extra)
    return out or None


def _build_request(
    op: str | Request,
    path: str | bytes | None,
    value: Any,
    opts: dict[str, Any] | None,
    params: Sequence[Any] | None,
) -> Request:
    if isinstance(op, Request):
        return op
    if params is not None:
        opts = dict(opts) if opts is not None else {}
        opts["params"] = list(params)
    return Request(op=op, path=path, value=value, opts=opts)


class _OperationsMixin:
    """Shared convenience operations implemented over `self.call(...)`."""

    def call(
        self,
        op: str | Request,
        path: str | bytes | None = None,
        value: Any = None,
        opts: dict[str, Any] | None = None,
        *,
        params: Sequence[Any] | None = None,
    ) -> Any:
        raise NotImplementedError

    # --- Connection & Server Admin ---

    def ping(self, msg: Any = None) -> Any:
        return self.call("ping", value=msg)

    def hello(self) -> dict[str, Any]:
        return self.call("hello")

    def info(self) -> dict[str, Any]:
        return self.call("info")

    def metrics(self) -> dict[str, Any]:
        return self.call("metrics")

    def dbsize(self) -> int:
        return self.call("dbsize")

    def flush(self, *, consistency: str | None = None) -> bool:
        return self.call("flush", opts=_build_opts(consistency=consistency))

    def save(self, *, all: bool = False) -> int:
        return self.call("save", opts={"all": True} if all else None)

    def memory_usage(self, path: str | bytes) -> int | None:
        return self.call("memory.usage", path=path)

    def memory_stats(self) -> dict[str, Any]:
        return self.call("memory.stats")

    def memory_top(self, limit: int = 10) -> list[Any]:
        return self.call("memory.top", opts={"limit": limit})

    def shard_set_depth(self, prefix: str, depth: int) -> bool:
        return self.call("shard.set_depth", path=prefix, value=depth)

    def shard_del_depth(self, prefix: str) -> bool:
        return self.call("shard.del_depth", path=prefix)

    def shard_rules(self) -> dict[str, int]:
        return self.call("shard.rules")

    def shard_route(self, path: str) -> dict[str, Any]:
        return self.call("shard.route", path=path)

    def shard_stats(self) -> list[dict[str, Any]]:
        return self.call("shard.stats")

    def cluster_topology(self) -> dict[str, Any]:
        return self.call("cluster.topology")

    def cluster_drain(self, node: str | None = None) -> dict[str, Any]:
        return self.call("cluster.drain", value=node)

    def cluster_upgrade(self) -> dict[str, Any]:
        return self.call("cluster.upgrade")

    # --- Tree Operations ---

    def get(
        self,
        path: str | bytes,
        *,
        params: Sequence[Any] | None = None,
        consistency: str | None = None,
    ) -> Any:
        return self.call(
            "get",
            path=path,
            opts=_build_opts(consistency=consistency),
            params=params,
        )

    @overload
    def get_as(
        self,
        path: str | bytes,
        model_type: type[_T],
        *,
        consistency: str | None = None,
        params: Sequence[Any] | None = None,
    ) -> _T | None: ...

    @overload
    def get_as(
        self,
        path: str | bytes,
        model_type: Any,
        *,
        consistency: str | None = None,
        params: Sequence[Any] | None = None,
    ) -> Any: ...

    def get_as(
        self,
        path: str | bytes,
        model_type: Any,
        *,
        consistency: str | None = None,
        params: Sequence[Any] | None = None,
    ) -> Any:
        """Fetch a value at ``path`` and hydrate it into ``model_type``.

        Returns ``None`` if the path does not exist (or stores null).
        """
        raw = self.get(path, params=params, consistency=consistency)
        if raw is None:
            return None
        return from_value(raw, model_type)

    def get_meta(
        self,
        path: str | bytes,
        *,
        params: Sequence[Any] | None = None,
        consistency: str | None = None,
    ) -> dict[str, Any] | None:
        return self.call(
            "get_meta",
            path=path,
            opts=_build_opts(consistency=consistency),
            params=params,
        )

    def set(
        self,
        path: str | bytes,
        value: Any,
        *,
        ttl_ms: int | None = None,
        ttl_s: int | None = None,
        idle_ttl_ms: int | None = None,
        expires_at: datetime.datetime | None = None,
        nx: bool = False,
        xx: bool = False,
        keep_ttl: bool = False,
        if_version: int | None = None,
        params: Sequence[Any] | None = None,
        consistency: str | None = None,
    ) -> bool:
        opts = _build_opts(
            ttl_ms=ttl_ms,
            ttl_s=ttl_s,
            idle_ttl_ms=idle_ttl_ms,
            expires_at=expires_at,
            nx=nx,
            xx=xx,
            keep_ttl=keep_ttl,
            if_version=if_version,
            consistency=consistency,
        )
        return self.call(
            "set", path=path, value=to_value(value), opts=opts, params=params
        )

    def set_model(
        self,
        path: str | bytes,
        obj: Any,
        *,
        ttl_ms: int | None = None,
        ttl_s: int | None = None,
        idle_ttl_ms: int | None = None,
        expires_at: datetime.datetime | None = None,
        nx: bool = False,
        xx: bool = False,
        keep_ttl: bool = False,
        if_version: int | None = None,
        params: Sequence[Any] | None = None,
        consistency: str | None = None,
    ) -> bool:
        """Convert a dataclass, Pydantic v2 model, or mapped value and store at ``path``."""
        return self.set(
            path,
            obj,
            ttl_ms=ttl_ms,
            ttl_s=ttl_s,
            idle_ttl_ms=idle_ttl_ms,
            expires_at=expires_at,
            nx=nx,
            xx=xx,
            keep_ttl=keep_ttl,
            if_version=if_version,
            params=params,
            consistency=consistency,
        )

    def merge(
        self,
        path: str | bytes,
        value: Any,
        *,
        ttl_ms: int | None = None,
        ttl_s: int | None = None,
        expires_at: datetime.datetime | None = None,
        params: Sequence[Any] | None = None,
        consistency: str | None = None,
    ) -> bool:
        opts = _build_opts(
            ttl_ms=ttl_ms,
            ttl_s=ttl_s,
            expires_at=expires_at,
            consistency=consistency,
        )
        return self.call(
            "merge", path=path, value=to_value(value), opts=opts, params=params
        )

    def delete(
        self,
        path: str | bytes,
        *,
        params: Sequence[Any] | None = None,
        consistency: str | None = None,
    ) -> int:
        return self.call(
            "del",
            path=path,
            opts=_build_opts(consistency=consistency),
            params=params,
        )

    del_ = delete

    def exists(
        self,
        path: str | bytes,
        *,
        params: Sequence[Any] | None = None,
        consistency: str | None = None,
    ) -> bool:
        return self.call(
            "exists",
            path=path,
            opts=_build_opts(consistency=consistency),
            params=params,
        )

    def type(
        self,
        path: str | bytes,
        *,
        params: Sequence[Any] | None = None,
        consistency: str | None = None,
    ) -> str:
        return self.call(
            "type",
            path=path,
            opts=_build_opts(consistency=consistency),
            params=params,
        )

    def children(
        self,
        path: str | bytes = ".",
        *,
        consistency: str | None = None,
    ) -> list[str]:
        return self.call(
            "children", path=path, opts=_build_opts(consistency=consistency)
        )

    def incr(
        self,
        path: str | bytes,
        delta: int = 1,
        *,
        params: Sequence[Any] | None = None,
        consistency: str | None = None,
    ) -> int:
        return self.call(
            "incr",
            path=path,
            value=None if delta == 1 else delta,
            opts=_build_opts(consistency=consistency),
            params=params,
        )

    def decr(
        self,
        path: str | bytes,
        delta: int = 1,
        *,
        params: Sequence[Any] | None = None,
        consistency: str | None = None,
    ) -> int:
        return self.call(
            "decr",
            path=path,
            value=None if delta == 1 else delta,
            opts=_build_opts(consistency=consistency),
            params=params,
        )

    def incr_float(
        self,
        path: str | bytes,
        delta: float,
        *,
        params: Sequence[Any] | None = None,
        consistency: str | None = None,
    ) -> float:
        return self.call(
            "incr_float",
            path=path,
            value=float(delta),
            opts=_build_opts(consistency=consistency),
            params=params,
        )

    def toggle(
        self,
        path: str | bytes,
        *,
        params: Sequence[Any] | None = None,
        consistency: str | None = None,
    ) -> bool:
        return self.call(
            "toggle",
            path=path,
            opts=_build_opts(consistency=consistency),
            params=params,
        )

    def expire(
        self,
        path: str | bytes,
        *,
        ttl_ms: int | None = None,
        ttl_s: int | None = None,
        idle_ttl_ms: int | None = None,
        expires_at: datetime.datetime | None = None,
        params: Sequence[Any] | None = None,
        consistency: str | None = None,
    ) -> bool:
        opts = _build_opts(
            ttl_ms=ttl_ms,
            ttl_s=ttl_s,
            idle_ttl_ms=idle_ttl_ms,
            expires_at=expires_at,
            consistency=consistency,
        )
        return self.call("expire", path=path, opts=opts, params=params)

    def persist(
        self,
        path: str | bytes,
        *,
        params: Sequence[Any] | None = None,
        consistency: str | None = None,
    ) -> bool:
        return self.call(
            "persist",
            path=path,
            opts=_build_opts(consistency=consistency),
            params=params,
        )

    def touch(
        self,
        path: str | bytes,
        *,
        params: Sequence[Any] | None = None,
        consistency: str | None = None,
    ) -> bool:
        return self.call(
            "touch",
            path=path,
            opts=_build_opts(consistency=consistency),
            params=params,
        )

    def pttl(
        self,
        path: str | bytes,
        *,
        params: Sequence[Any] | None = None,
        consistency: str | None = None,
    ) -> int:
        return self.call(
            "pttl",
            path=path,
            opts=_build_opts(consistency=consistency),
            params=params,
        )

    def ttl(
        self,
        path: str | bytes,
        *,
        params: Sequence[Any] | None = None,
        consistency: str | None = None,
    ) -> int:
        ms = self.pttl(path, params=params, consistency=consistency)
        return ms if ms < 0 else (ms + 500) // 1000

    def batch(
        self,
        ops: Sequence[Request | Sequence[Any]],
        *,
        guards: Sequence[dict[str, Any]] | None = None,
        path: str | bytes | None = None,
        consistency: str | None = None,
    ) -> dict[str, Any]:
        opts = _build_opts(consistency=consistency)
        if guards:
            opts = _merge_opts(opts, {"guards": list(guards)})
        encoded_ops = [_coerce_request(op).to_list() for op in ops]
        return self.call("batch", path=path, value=encoded_ops, opts=opts)

    # --- Leases ---

    def lease_acquire(
        self,
        path: str | bytes,
        ttl_ms: int,
        owner: str,
        *,
        consistency: str | None = None,
    ) -> dict[str, Any]:
        opts = _merge_opts(_build_opts(consistency=consistency), {"ttl_ms": ttl_ms})
        return self.call("lease.acquire", path=path, value=owner, opts=opts)

    def lease_renew(
        self,
        path: str | bytes,
        fence: int,
        ttl_ms: int,
        *,
        consistency: str | None = None,
    ) -> dict[str, Any]:
        opts = _merge_opts(_build_opts(consistency=consistency), {"ttl_ms": ttl_ms})
        return self.call("lease.renew", path=path, value=fence, opts=opts)

    def lease_release(
        self,
        path: str | bytes,
        fence: int,
        *,
        consistency: str | None = None,
    ) -> bool:
        return self.call(
            "lease.release",
            path=path,
            value=fence,
            opts=_build_opts(consistency=consistency),
        )

    # --- Lists ---

    def list_push(
        self,
        path: str | bytes,
        values: Iterable[Any],
        *,
        left: bool = False,
        consistency: str | None = None,
    ) -> int:
        extra = {"left": True} if left else None
        opts = _merge_opts(_build_opts(consistency=consistency), extra)
        return self.call("list.push", path=path, value=list(values), opts=opts)

    def list_pop(
        self,
        path: str | bytes,
        *,
        left: bool = False,
        consistency: str | None = None,
    ) -> Any:
        extra = {"left": True} if left else None
        opts = _merge_opts(_build_opts(consistency=consistency), extra)
        return self.call("list.pop", path=path, opts=opts)

    def list_range(
        self,
        path: str | bytes,
        start: int = 0,
        stop: int = -1,
        *,
        consistency: str | None = None,
    ) -> list[Any]:
        opts = _merge_opts(
            _build_opts(consistency=consistency), {"start": start, "stop": stop}
        )
        return self.call("list.range", path=path, opts=opts)

    def list_len(
        self,
        path: str | bytes,
        *,
        consistency: str | None = None,
    ) -> int:
        return self.call(
            "list.len", path=path, opts=_build_opts(consistency=consistency)
        )

    # --- Sets ---

    def set_add(
        self,
        path: str | bytes,
        members: Iterable[Any],
        *,
        consistency: str | None = None,
    ) -> int:
        return self.call(
            "set.add",
            path=path,
            value=list(members),
            opts=_build_opts(consistency=consistency),
        )

    def set_rem(
        self,
        path: str | bytes,
        members: Iterable[Any],
        *,
        consistency: str | None = None,
    ) -> int:
        return self.call(
            "set.rem",
            path=path,
            value=list(members),
            opts=_build_opts(consistency=consistency),
        )

    def set_members(
        self,
        path: str | bytes,
        *,
        consistency: str | None = None,
    ) -> Any:
        return self.call(
            "set.members", path=path, opts=_build_opts(consistency=consistency)
        )

    def set_is_member(
        self,
        path: str | bytes,
        member: Any,
        *,
        consistency: str | None = None,
    ) -> bool:
        return self.call(
            "set.is_member",
            path=path,
            value=member,
            opts=_build_opts(consistency=consistency),
        )

    def set_card(
        self,
        path: str | bytes,
        *,
        consistency: str | None = None,
    ) -> int:
        return self.call(
            "set.card", path=path, opts=_build_opts(consistency=consistency)
        )

    # --- Sorted Sets ---

    def zset_add(
        self,
        path: str | bytes,
        entries_or_member: Any,
        score: float | int | None = None,
        *,
        consistency: str | None = None,
    ) -> int:
        if score is not None:
            pairs: list[list[Any]] = [[entries_or_member, float(score)]]
        elif isinstance(entries_or_member, Mapping):
            pairs = [[m, float(s)] for m, s in entries_or_member.items()]
        else:
            pairs = [[pair[0], float(pair[1])] for pair in entries_or_member]
        return self.call(
            "zset.add",
            path=path,
            value=pairs,
            opts=_build_opts(consistency=consistency),
        )

    def zset_rem(
        self,
        path: str | bytes,
        members: Iterable[Any],
        *,
        consistency: str | None = None,
    ) -> int:
        return self.call(
            "zset.rem",
            path=path,
            value=list(members),
            opts=_build_opts(consistency=consistency),
        )

    def zset_score(
        self,
        path: str | bytes,
        member: Any,
        *,
        consistency: str | None = None,
    ) -> float | None:
        return self.call(
            "zset.score",
            path=path,
            value=member,
            opts=_build_opts(consistency=consistency),
        )

    def zset_rank(
        self,
        path: str | bytes,
        member: Any,
        *,
        reverse: bool = False,
        consistency: str | None = None,
    ) -> int | None:
        opts = _merge_opts(_build_opts(consistency=consistency), {"reverse": reverse})
        return self.call("zset.rank", path=path, value=member, opts=opts)

    def zset_range(
        self,
        path: str | bytes,
        start: int = 0,
        stop: int = -1,
        *,
        reverse: bool = False,
        consistency: str | None = None,
    ) -> list[dict[str, Any]]:
        opts = _merge_opts(
            _build_opts(consistency=consistency),
            {"start": start, "stop": stop, "reverse": reverse},
        )
        return self.call("zset.range", path=path, opts=opts)

    def zset_range_by_score(
        self,
        path: str | bytes,
        min: float | int | None = None,
        max: float | int | None = None,
        *,
        limit: int | None = None,
        reverse: bool = False,
        consistency: str | None = None,
    ) -> list[dict[str, Any]]:
        extra: dict[str, Any] = {}
        if min is not None:
            extra["min"] = float(min)
        if max is not None:
            extra["max"] = float(max)
        if limit is not None:
            extra["limit"] = limit
        if reverse:
            extra["reverse"] = True
        opts = _merge_opts(_build_opts(consistency=consistency), extra)
        return self.call("zset.range_by_score", path=path, opts=opts)

    def zset_incr(
        self,
        path: str | bytes,
        member: Any,
        delta: float | int,
        *,
        consistency: str | None = None,
    ) -> float:
        opts = _merge_opts(
            _build_opts(consistency=consistency), {"delta": float(delta)}
        )
        return self.call("zset.incr", path=path, value=member, opts=opts)

    def zset_card(
        self,
        path: str | bytes,
        *,
        consistency: str | None = None,
    ) -> int:
        return self.call(
            "zset.card", path=path, opts=_build_opts(consistency=consistency)
        )

    def zset_pop_min(
        self,
        path: str | bytes,
        count: int | None = None,
        *,
        consistency: str | None = None,
    ) -> list[dict[str, Any]]:
        extra = {"count": count} if count is not None else None
        opts = _merge_opts(_build_opts(consistency=consistency), extra)
        return self.call("zset.pop_min", path=path, opts=opts)

    def zset_pop_max(
        self,
        path: str | bytes,
        count: int | None = None,
        *,
        consistency: str | None = None,
    ) -> list[dict[str, Any]]:
        extra = {"count": count} if count is not None else None
        opts = _merge_opts(_build_opts(consistency=consistency), extra)
        return self.call("zset.pop_max", path=path, opts=opts)

    # --- Streams ---

    def stream_add(
        self,
        path: str | bytes,
        payload: Any = None,
        *,
        max_len: int | None = None,
        max_age_ms: int | None = None,
        id: str | None = None,
        consistency: str | None = None,
    ) -> str:
        extra: dict[str, Any] = {}
        if max_len is not None:
            extra["max_len"] = max_len
        if max_age_ms is not None:
            extra["max_age_ms"] = max_age_ms
        if id is not None:
            extra["id"] = id
        opts = _merge_opts(_build_opts(consistency=consistency), extra)
        return self.call("stream.add", path=path, value=payload, opts=opts)

    def stream_range(
        self,
        path: str | bytes,
        start: str = "-",
        stop: str = "+",
        count: int | None = None,
        *,
        consistency: str | None = None,
    ) -> list[dict[str, Any]]:
        extra: dict[str, Any] = {"start": start, "end": stop}
        if count is not None:
            extra["count"] = count
        opts = _merge_opts(_build_opts(consistency=consistency), extra)
        return self.call("stream.range", path=path, opts=opts)

    def stream_len(
        self,
        path: str | bytes,
        *,
        consistency: str | None = None,
    ) -> int:
        return self.call(
            "stream.len", path=path, opts=_build_opts(consistency=consistency)
        )

    def stream_trim(
        self,
        path: str | bytes,
        *,
        max_len: int | None = None,
        max_age_ms: int | None = None,
        consistency: str | None = None,
    ) -> int:
        extra: dict[str, Any] = {}
        if max_len is not None:
            extra["max_len"] = max_len
        if max_age_ms is not None:
            extra["max_age_ms"] = max_age_ms
        opts = _merge_opts(_build_opts(consistency=consistency), extra)
        return self.call("stream.trim", path=path, opts=opts)

    def stream_group_create(
        self,
        path: str | bytes,
        group: str,
        start: str = "$",
        *,
        mkstream: bool = True,
        consistency: str | None = None,
    ) -> bool:
        extra: dict[str, Any] = {"group": group, "start": start}
        if not mkstream:
            extra["mkstream"] = False
        opts = _merge_opts(_build_opts(consistency=consistency), extra)
        return self.call("stream.group.create", path=path, opts=opts)

    def stream_group_read(
        self,
        path: str | bytes,
        group: str,
        consumer: str,
        count: int = 10,
        *,
        consistency: str | None = None,
    ) -> list[dict[str, Any]]:
        extra: dict[str, Any] = {
            "group": group,
            "consumer": consumer,
            "count": count,
        }
        opts = _merge_opts(_build_opts(consistency=consistency), extra)
        return self.call("stream.group.read", path=path, opts=opts)

    def stream_group_ack(
        self,
        path: str | bytes,
        group: str,
        ids: Iterable[str],
        *,
        consistency: str | None = None,
    ) -> int:
        opts = _merge_opts(_build_opts(consistency=consistency), {"group": group})
        return self.call("stream.group.ack", path=path, value=list(ids), opts=opts)

    def stream_group_pending(
        self,
        path: str | bytes,
        group: str,
        consumer: str | None = None,
        *,
        consistency: str | None = None,
    ) -> list[dict[str, Any]]:
        extra: dict[str, Any] = {"group": group}
        if consumer is not None:
            extra["consumer"] = consumer
        opts = _merge_opts(_build_opts(consistency=consistency), extra)
        return self.call("stream.group.pending", path=path, opts=opts)

    # --- Bloom, HLL, Time Series, Bitmaps ---

    def bloom_add(
        self,
        path: str | bytes,
        items: Any,
        *,
        capacity: int | None = None,
        error_rate: float | None = None,
        consistency: str | None = None,
    ) -> int:
        extra: dict[str, Any] = {}
        if capacity is not None:
            extra["capacity"] = capacity
        if error_rate is not None:
            extra["error_rate"] = float(error_rate)
        opts = _merge_opts(_build_opts(consistency=consistency), extra)
        val = list(items) if isinstance(items, (list, tuple, set, frozenset)) else [items]
        return self.call("bloom.add", path=path, value=val, opts=opts)

    def bloom_exists(
        self,
        path: str | bytes,
        item: Any,
        *,
        consistency: str | None = None,
    ) -> bool:
        return self.call(
            "bloom.exists",
            path=path,
            value=item,
            opts=_build_opts(consistency=consistency),
        )

    def bloom_info(
        self,
        path: str | bytes,
        *,
        consistency: str | None = None,
    ) -> dict[str, Any] | None:
        return self.call(
            "bloom.info", path=path, opts=_build_opts(consistency=consistency)
        )

    def hll_add(
        self,
        path: str | bytes,
        items: Iterable[Any],
        *,
        consistency: str | None = None,
    ) -> bool:
        return self.call(
            "hll.add",
            path=path,
            value=list(items),
            opts=_build_opts(consistency=consistency),
        )

    def hll_count(
        self,
        path: str | bytes,
        *,
        consistency: str | None = None,
    ) -> int:
        return self.call(
            "hll.count", path=path, opts=_build_opts(consistency=consistency)
        )

    def hll_merge(
        self,
        path: str | bytes,
        sources: Iterable[str],
        *,
        consistency: str | None = None,
    ) -> int:
        opts = _merge_opts(
            _build_opts(consistency=consistency), {"sources": list(sources)}
        )
        return self.call("hll.merge", path=path, opts=opts)

    def ts_add(
        self,
        path: str | bytes,
        value: float | int,
        *,
        timestamp_ms: int | None = None,
        max_len: int | None = None,
        max_age_ms: int | None = None,
        consistency: str | None = None,
    ) -> list[Any]:
        extra: dict[str, Any] = {}
        if timestamp_ms is not None:
            extra["timestamp_ms"] = timestamp_ms
        if max_len is not None:
            extra["max_len"] = max_len
        if max_age_ms is not None:
            extra["max_age_ms"] = max_age_ms
        opts = _merge_opts(_build_opts(consistency=consistency), extra)
        return self.call("ts.add", path=path, value=float(value), opts=opts)

    def ts_range(
        self,
        path: str | bytes,
        *,
        from_ms: int | None = None,
        to_ms: int | None = None,
        consistency: str | None = None,
    ) -> list[list[Any]]:
        extra: dict[str, Any] = {}
        if from_ms is not None:
            extra["from_ms"] = from_ms
        if to_ms is not None:
            extra["to_ms"] = to_ms
        opts = _merge_opts(_build_opts(consistency=consistency), extra)
        return self.call("ts.range", path=path, opts=opts)

    def ts_latest(
        self,
        path: str | bytes,
        *,
        consistency: str | None = None,
    ) -> list[Any] | None:
        return self.call(
            "ts.latest", path=path, opts=_build_opts(consistency=consistency)
        )

    def ts_aggregate(
        self,
        path: str | bytes,
        agg: str,
        bucket_ms: int,
        *,
        from_ms: int | None = None,
        to_ms: int | None = None,
        consistency: str | None = None,
    ) -> list[list[Any]]:
        extra: dict[str, Any] = {"agg": agg, "bucket_ms": bucket_ms}
        if from_ms is not None:
            extra["from_ms"] = from_ms
        if to_ms is not None:
            extra["to_ms"] = to_ms
        opts = _merge_opts(_build_opts(consistency=consistency), extra)
        return self.call("ts.aggregate", path=path, opts=opts)

    def ts_len(
        self,
        path: str | bytes,
        *,
        consistency: str | None = None,
    ) -> int:
        return self.call(
            "ts.len", path=path, opts=_build_opts(consistency=consistency)
        )

    def bit_get(
        self,
        path: str | bytes,
        offset: int,
        *,
        consistency: str | None = None,
    ) -> int:
        opts = _merge_opts(_build_opts(consistency=consistency), {"offset": offset})
        return self.call("bit.get", path=path, opts=opts)

    def bit_set(
        self,
        path: str | bytes,
        offset: int,
        value: int,
        *,
        consistency: str | None = None,
    ) -> int:
        opts = _merge_opts(_build_opts(consistency=consistency), {"offset": offset})
        return self.call("bit.set", path=path, value=value, opts=opts)

    def bit_count(
        self,
        path: str | bytes,
        *,
        start: int | None = None,
        end: int | None = None,
        consistency: str | None = None,
    ) -> int:
        extra: dict[str, Any] = {}
        if start is not None:
            extra["start"] = start
        if end is not None:
            extra["end"] = end
        opts = _merge_opts(_build_opts(consistency=consistency), extra)
        return self.call("bit.count", path=path, opts=opts)

    def bit_op(
        self,
        path: str | bytes,
        op: str,
        sources: Iterable[str],
        *,
        consistency: str | None = None,
    ) -> int:
        opts = _merge_opts(
            _build_opts(consistency=consistency),
            {"op": op, "sources": list(sources)},
        )
        return self.call("bit.op", path=path, opts=opts)

    # --- Secondary Indexes ---

    def index_create(self, name: str, prefix: str, field: str) -> dict[str, Any]:
        return self.call(
            "index.create", path=prefix, opts={"name": name, "field": field}
        )

    def index_drop(self, name: str) -> bool:
        return self.call("index.drop", opts={"name": name})

    def index_list(self) -> list[dict[str, Any]]:
        return self.call("index.list")

    def index_query(
        self,
        name: str,
        value: Any,
        *,
        include_values: bool = False,
        consistency: str | None = None,
    ) -> Any:
        extra: dict[str, Any] = {"name": name}
        if include_values:
            extra["include_values"] = True
        opts = _merge_opts(_build_opts(consistency=consistency), extra)
        return self.call("index.query", value=value, opts=opts)

    # --- Objects ---

    def call_method(
        self,
        path: str,
        arguments: Any = None,
        *,
        consistency: str | None = None,
    ) -> Any:
        """Have an object do something. ``path`` ends with the name of the method.

        ``arguments`` is a dict, or anything that maps to one. Unless ``consistency`` says
        something else, this waits in a cluster until the effects are durable.

        Raises ``ClientError`` with the code ``REFUSED`` if the method returned an error.
        Nothing has changed then.
        """
        return self.call(
            "call",
            path=path,
            value=to_value(arguments),
            opts=_build_opts(consistency=consistency),
        )

    def gate_check(self, path: str = ".", examples: int = 20) -> dict[str, Any]:
        """Ask the gates whether what is at ``path`` already would be accepted.

        Changes nothing.
        """
        return self.call("gate.check", path=path, opts={"examples": examples})

    # --- Plugins ---

    def plugin_put(self, data: bytes) -> str:
        """Upload a component or its settings.

        Returns the hash that ``plugin_attach`` needs.
        """
        return self.call("plugin.put", value=data)["digest"]

    def plugin_attach(
        self,
        pattern: str,
        name: str,
        component: str | None = None,
        settings: str | None = None,
        *,
        report: bool | None = None,
        instructions: int | None = None,
        isolated: bool | None = None,
        force: bool = False,
    ) -> dict[str, Any]:
        """Attach a component to the objects at ``pattern``.

        This replaces the one with the same pattern and name. ``component`` and ``settings``
        are hashes from ``plugin_put``. Everything that isn't given stays as it is, also
        with a new ``component``. An empty text for ``settings`` removes them. With
        ``report``, it only counts what it would refuse.

        Returns once all nodes use it, which can take more than 30 seconds. If it validates
        changes, everything that is there already is checked first. If any of that is refused,
        this raises ``ClientError`` with the code ``INVALIDDATA`` and changes nothing, unless
        ``force`` is true.
        """
        opts: dict[str, Any] = {"pattern": pattern, "name": name}
        if component is not None:
            opts["component"] = component
        if settings is not None:
            opts["settings"] = settings
        if report is not None:
            opts["mode"] = "report" if report else "enforce"
        if instructions is not None:
            opts["instructions"] = instructions
        if isolated is not None:
            opts["isolated"] = isolated
        if force:
            opts["force"] = True
        return self.call("plugin.attach", opts=opts)

    def plugin_roll_back(
        self, pattern: str, name: str, *, force: bool = False
    ) -> dict[str, Any]:
        """Go back to the version of a plugin that was there before.

        Doing it twice leads back, so a ``ClusterClient`` doesn't repeat it if it can't know
        whether it was done. ``plugin_list`` tells after such an error.
        """
        opts: dict[str, Any] = {"pattern": pattern, "name": name, "former": True}
        if force:
            opts["force"] = True
        return self.call("plugin.attach", opts=opts)

    def plugin_detach(self, pattern: str, name: str) -> dict[str, Any]:
        return self.call("plugin.detach", opts={"pattern": pattern, "name": name})

    def plugin_list(self) -> dict[str, Any]:
        """What is attached, and which nodes can use it."""
        return self.call("plugin.list")

    def plugin_prune(self) -> list[str]:
        """Delete components and settings that aren't attached, and weren't until the last change.

        Returns their hashes.
        """
        return self.call("plugin.prune")["deleted"]


class _AuthMixin(_OperationsMixin):
    """What concerns the connections of a client, and so isn't for its views."""

    def hello(self, token: str | None = None) -> dict[str, Any]:
        opts = {"token": token} if token is not None else None
        return self.call("hello", opts=opts)

    def auth(self, token: str) -> dict[str, Any]:
        return self.call("auth", value=token)


class _ConnectionOperationsMixin(_OperationsMixin):
    """What a single connection can do besides ``_OperationsMixin``.

    Everything here is sent with ``call_request`` or ``_subscribe``.
    """

    def call_request(
        self,
        request: Request,
        *,
        forwarded: bool = False,
        timeout: float | None = None,
    ) -> Any:
        raise NotImplementedError

    def _subscribe(
        self,
        request: Request,
        *,
        buffer_size: int = 64,
        forwarded: bool = False,
    ) -> Subscription:
        raise NotImplementedError

    def call(
        self,
        op: str | Request,
        path: str | bytes | None = None,
        value: Any = None,
        opts: dict[str, Any] | None = None,
        *,
        params: Sequence[Any] | None = None,
        forwarded: bool = False,
        timeout: float | None = None,
    ) -> Any:
        req = _build_request(op, path, value, opts, params)
        return self.call_request(req, forwarded=forwarded, timeout=timeout)

    def prepare_path(self, path: str | bytes) -> bytes:
        """Prepare a path template or binary IR plan and return its 6-byte 'PH' handle."""
        result = self.call("path.prepare", path=path)
        if not isinstance(result, bytes):
            raise ProtocolError(
                f"Expected bytes handle from path.prepare, got {type(result).__name__}"
            )
        return result

    # --- Live Push Subscriptions ---

    def watch(self, path: str = ".", *, buffer_size: int = 64) -> Subscription:
        return self._subscribe(Request("watch", path=path), buffer_size=buffer_size)

    def stream_follow(
        self, path: str, after: str = "$", *, buffer_size: int = 64
    ) -> Subscription:
        return self._subscribe(
            Request("stream.follow", path=path, opts={"after": after}),
            buffer_size=buffer_size,
        )

    def live_query(
        self, query_path: str, *, buffer_size: int = 64
    ) -> Subscription:
        return self._subscribe(
            Request("live_query", path=query_path), buffer_size=buffer_size
        )


class _Identity:
    """Somebody who uses the application, so that a client can do something on their behalf."""

    __slots__ = ("_value",)

    def __init__(self, identity: Any) -> None:
        # A copy, so that changing what was passed in doesn't make this somebody else.
        self._value = cbor.decode(cbor.encode(to_value(identity)))
        if self._value is None:
            raise ValueError(
                "An identity can't be None. Without one, a request is from the application itself"
            )

    def on(self, request: Request | Sequence[Any]) -> Request:
        req = _coerce_request(request)
        return Request(
            op=req.op,
            path=req.path,
            value=req.value,
            opts={**(req.opts or {}), "identity": self._value},
        )


class IdentifiedClient(_ConnectionOperationsMixin):
    """What ``Client.with_identity`` returns.

    It uses the same connection, but all requests have the identity, whatever their own options
    say. It isn't a ``Client``, so that nothing can be used by mistake that wouldn't add that.
    """

    def __init__(self, client: Client, identity: Any) -> None:
        self._client = client
        self._identity = _Identity(identity)

    def call_request(
        self,
        request: Request,
        *,
        forwarded: bool = False,
        timeout: float | None = None,
    ) -> Any:
        return self._client.call_request(
            self._identity.on(request), forwarded=forwarded, timeout=timeout
        )

    def send_no_reply(
        self,
        op: str | Request,
        path: str | bytes | None = None,
        value: Any = None,
        opts: dict[str, Any] | None = None,
    ) -> None:
        """See ``Client.send_no_reply``."""
        self._client.send_no_reply(
            self._identity.on(_build_request(op, path, value, opts, None))
        )

    def pipeline(self, requests: Sequence[Request | Sequence[Any]]) -> list[Any]:
        """See ``Client.pipeline``."""
        return self._client.pipeline([self._identity.on(r) for r in requests])

    def _subscribe(
        self,
        request: Request,
        *,
        buffer_size: int = 64,
        forwarded: bool = False,
    ) -> Subscription:
        return self._client._subscribe(
            self._identity.on(request), buffer_size=buffer_size, forwarded=forwarded
        )

    def unsubscribe(self, sub: Subscription) -> bool:
        """See ``Client.unsubscribe``."""
        return self._client.unsubscribe(sub)


class _PendingWaiter:
    __slots__ = ("event", "frame", "error")

    def __init__(self) -> None:
        self.event = threading.Event()
        self.frame: Frame | None = None
        self.error: BaseException | None = None

    def resolve(self, frame: Frame) -> None:
        self.frame = frame
        self.event.set()

    def fail(self, error: BaseException) -> None:
        self.error = error
        self.event.set()


class _PipelineBatch:
    __slots__ = ("base_id", "count", "frames", "remaining", "done", "error")

    def __init__(self, base_id: int, count: int) -> None:
        self.base_id = base_id
        self.count = count
        self.frames: list[Frame | None] = [None] * count
        self.remaining = count
        self.done = threading.Event()
        self.error: BaseException | None = None

    def covers(self, frame_id: int) -> bool:
        return 0 <= frame_id - self.base_id < self.count

    def deliver(self, frame: Frame) -> bool:
        self.frames[frame.id - self.base_id] = frame
        self.remaining -= 1
        if self.remaining == 0:
            self.done.set()
            return True
        return False

    def fail(self, error: BaseException) -> None:
        self.error = error
        self.done.set()


class _Failure:
    """The error of one request of a pipeline."""

    __slots__ = ("error",)

    def __init__(self, error: BaseException) -> None:
        self.error = error


def _deciding_error(outcomes: list[Any]) -> BaseException | None:
    """The error of a pipeline as a whole: that of the connection, or else the first one."""
    errors = [outcome.error for outcome in outcomes if isinstance(outcome, _Failure)]
    lost = next((error for error in errors if isinstance(error, OSError)), None)
    return lost or (errors[0] if errors else None)


def _maybe_sent(error: BaseException) -> BaseException:
    """The error of something of which a part, or an earlier attempt, may have been sent.

    A ``NotSentError`` would promise that it had no effect.
    """
    if not isinstance(error, NotSentError):
        return error
    lost = OSError(str(error))
    lost.__cause__ = error
    return lost


class Client(_AuthMixin, _ConnectionOperationsMixin):
    """Thread-safe multiplexed binary CBOR client for Tremula.

    A background reader thread demultiplexes Response, Error, and Push frames by id,
    allowing concurrent requests, pipelines, and live subscriptions on a single socket.
    """

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = DEFAULT_PORT,
        *,
        token: str | None = None,
        tls: bool | ssl.SSLContext = False,
        tls_ca: str | None = None,
        tls_name: str | None = None,
        connect_timeout: float | None = 5.0,
        _sock: socket.socket | None = None,
    ) -> None:
        if _sock is not None:
            sock = _sock
        else:
            raw_sock = socket.create_connection((host, port), timeout=connect_timeout)
            raw_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            if tls or tls_ca is not None:
                if isinstance(tls, ssl.SSLContext):
                    ctx = tls
                else:
                    ctx = ssl.create_default_context(cafile=tls_ca)
                raw_sock.settimeout(connect_timeout)
                try:
                    sock = ctx.wrap_socket(
                        raw_sock, server_hostname=tls_name or host
                    )
                except BaseException:
                    raw_sock.close()
                    raise
            else:
                sock = raw_sock

        sock.settimeout(None)
        self._sock: socket.socket = sock
        self._write_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._next_id = 1
        self._pending: dict[int, _PendingWaiter] = {}
        self._batches: list[_PipelineBatch] = []
        self._subscriptions: dict[int, Subscription] = {}
        self._closed = False
        self._close_reason: str | None = None

        self._reader = threading.Thread(
            target=self._reader_loop,
            name="tremula-reader",
            daemon=True,
        )
        self._reader.start()

        if token is not None:
            try:
                self.auth(token)
            except BaseException:
                self.close()
                raise

    @classmethod
    def unix(
        cls,
        path: str,
        *,
        token: str | None = None,
        connect_timeout: float | None = 5.0,
    ) -> Client:
        """Connect to a Tremula server listening on a Unix domain socket."""
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(connect_timeout)
        try:
            sock.connect(path)
        except BaseException:
            sock.close()
            raise
        return cls(_sock=sock, token=token)

    def __enter__(self) -> Client:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def with_identity(self, identity: Any) -> IdentifiedClient:
        """This client on behalf of somebody who uses the application, such as ``{"user": 17}``.

        What that means is up to the gates of the server. It uses the same connection.

        Raises ``ValueError`` if there is no identity: a request without one is from the
        application itself, which may do everything that its token allows.
        """
        return IdentifiedClient(self, identity)

    @property
    def closed(self) -> bool:
        with self._state_lock:
            return self._closed

    def close(self) -> None:
        self._shut_down("Client is closed")

    def call_request(
        self,
        request: Request,
        *,
        forwarded: bool = False,
        timeout: float | None = None,
    ) -> Any:
        flags = FrameFlags.FORWARDED if forwarded else FrameFlags.NONE
        payload = request.encode_payload()
        waiter = _PendingWaiter()
        frame_id = self._register(1, lambda new_id: self._pending.__setitem__(new_id, waiter))
        self._write_payloads(frame_id, flags, (payload,))
        # If this is interrupted, the id stays in use until the late reply has arrived.
        return self._unwrap_frame(self._await_waiter(waiter, timeout))

    def send_no_reply(
        self,
        op: str | Request,
        path: str | bytes | None = None,
        value: Any = None,
        opts: dict[str, Any] | None = None,
    ) -> None:
        """Send a request with NO_REPLY flag and id 0 without waiting for a response."""
        with self._state_lock:
            if self._closed:
                raise NotSentError(self._close_reason or "Connection closed")
        req = op if isinstance(op, Request) else Request(op=op, path=path, value=value, opts=opts)
        self._write_payloads(CONNECTION_ID, FrameFlags.NO_REPLY, (req.encode_payload(),))

    def pipeline(self, requests: Sequence[Request | Sequence[Any]]) -> list[Any]:
        """Send requests pipelined in coalesced writes and return ordered results."""
        outcomes = self._pipeline_outcomes([_coerce_request(r) for r in requests])
        error = _deciding_error(outcomes)
        if error is not None:
            sent = any(
                not (isinstance(outcome, _Failure) and isinstance(outcome.error, NotSentError))
                for outcome in outcomes
            )
            raise _maybe_sent(error) if sent else error
        return outcomes

    def _pipeline_outcomes(self, requests: list[Request]) -> list[Any]:
        """Like ``pipeline``, but tells for each request what became of it.

        That is its result or a ``_Failure``. Requests are sent in portions, and none after one
        with an error. Those that were never sent for this reason are missing at the end.
        """
        outcomes: list[Any] = []
        while len(outcomes) < len(requests) and _deciding_error(outcomes) is None:
            chunk = requests[len(outcomes) : len(outcomes) + MAX_PIPELINE_BATCH]
            try:
                outcomes.extend(self._pipeline_batch(chunk))
            except NotSentError as exc:
                outcomes.extend([_Failure(exc)] * len(chunk))
        return outcomes

    def _pipeline_batch(self, chunk: list[Request]) -> list[Any]:
        # Before anything is sent, so that a value that can't be encoded doesn't end the connection.
        payloads = [request.encode_payload() for request in chunk]
        count = len(chunk)
        batch_holder: list[_PipelineBatch] = []

        def register_batch(base_id: int) -> None:
            b = _PipelineBatch(base_id, count)
            self._batches.append(b)
            batch_holder.append(b)

        base_id = self._register(count, register_batch)
        batch = batch_holder[0]
        try:
            self._write_payloads(base_id, FrameFlags.NONE, payloads)
        except OSError as exc:
            # So that nobody has to wait. Some may have been answered already.
            self._shut_down(str(exc) or "Write failed")
        except BaseException as exc:
            self._shut_down(f"Pipeline was interrupted: {exc}")
            raise

        batch.done.wait()
        return [self._outcome(frame, batch.error) for frame in batch.frames]

    def _outcome(self, frame: Frame | None, error: BaseException | None) -> Any:
        if frame is None:
            return _Failure(error or OSError("Connection closed"))
        try:
            return self._unwrap_frame(frame)
        except TremulaError as exc:
            return _Failure(exc)

    # --- Live Push Subscriptions ---

    def _subscribe(
        self,
        request: Request,
        *,
        buffer_size: int = 64,
        forwarded: bool = False,
    ) -> Subscription:
        flags = FrameFlags.FORWARDED if forwarded else FrameFlags.NONE
        payload = request.encode_payload()
        waiter = _PendingWaiter()
        sub_holder: list[Subscription] = []
        sub_path = request.path if isinstance(request.path, str) else "."

        def register_sub(new_id: int) -> None:
            sub = Subscription(new_id, sub_path, buffer_size=buffer_size)
            self._pending[new_id] = waiter
            self._subscriptions[new_id] = sub
            sub_holder.append(sub)

        frame_id = self._register(1, register_sub)
        sub = sub_holder[0]
        self._write_payloads(frame_id, flags, (payload,))
        try:
            sub._acknowledge(self._unwrap_frame(self._await_waiter(waiter, None)))
            return sub
        except ClientError:
            self._release(frame_id)
            raise
        except BaseException:
            # The server may send events with this id until it is told not to.
            sub._close()
            threading.Thread(
                target=self._abandon,
                args=(waiter, sub),
                name="tremula-unsub",
                daemon=True,
            ).start()
            raise

    def _abandon(self, waiter: _PendingWaiter, sub: Subscription) -> None:
        """End a subscription that nobody has got, once it is known whether there is one."""
        waiter.event.wait()
        if waiter.frame is not None and waiter.frame.frame_type == FrameType.ERROR:
            self._release(sub.id)
        else:
            self._safe_unsubscribe(sub)

    def unsubscribe(self, sub: Subscription) -> bool:
        """End a subscription and release its request id. Returns False if already ended."""
        with self._state_lock:
            if self._subscriptions.get(sub.id) is not sub:
                return False
            sub._unsubscribing += 1

        # The id isn't free until this is answered. Otherwise, it could end another subscription.
        try:
            was_active = bool(self.call("unsubscribe", value=sub.id))
        except Exception:
            self._unsubscribe_answered(sub, ended=False)
            raise
        self._unsubscribe_answered(sub, ended=True)
        sub._close()
        return was_active

    def _unsubscribe_answered(self, sub: Subscription, *, ended: bool) -> None:
        with self._state_lock:
            sub._unsubscribing -= 1
            sub._ended = sub._ended or ended
            self._forget_if_ended(sub)

    def _forget_if_ended(self, sub: Subscription) -> None:
        if (
            sub._ended
            and sub._unsubscribing == 0
            and self._subscriptions.get(sub.id) is sub
        ):
            del self._subscriptions[sub.id]

    # --- Internal Connection Management ---

    def _register(self, count: int, record: Any) -> int:
        with self._state_lock:
            if self._closed:
                raise NotSentError(self._close_reason or "Connection closed")
            base = self._next_id
            wrapped = False
            while True:
                if base + count - 1 > 0xFFFF:
                    if wrapped:
                        raise TremulaError("No free request ids on this connection")
                    wrapped = True
                    base = 1
                busy = self._highest_id_in_use(base, count)
                if busy is None:
                    break
                base = busy + 1
            self._next_id = base + count
            if self._next_id > 0xFFFF:
                self._next_id = 1
            record(base)
            return base

    def _release(self, frame_id: int) -> None:
        """Free an id that nothing will arrive for anymore."""
        with self._state_lock:
            self._pending.pop(frame_id, None)
            sub = self._subscriptions.pop(frame_id, None)
        if sub is not None:
            sub._close()

    def _highest_id_in_use(self, base: int, count: int) -> int | None:
        last = base + count - 1
        highest: int | None = None
        if count == 1:
            if base in self._pending or base in self._subscriptions:
                highest = base
        else:
            for used in self._pending:
                if base <= used <= last:
                    highest = used if highest is None or used > highest else highest
            for used in self._subscriptions:
                if base <= used <= last:
                    highest = used if highest is None or used > highest else highest
        for batch in self._batches:
            batch_last = batch.base_id + batch.count - 1
            if batch.base_id <= last and batch_last >= base:
                highest = (
                    batch_last
                    if highest is None or batch_last > highest
                    else highest
                )
        return highest

    def _write_payloads(
        self, start_id: int, flags: FrameFlags, payloads: Iterable[bytes]
    ) -> None:
        started = False
        try:
            with self._write_lock:
                buf = bytearray()
                next_id = start_id
                try:
                    for payload in payloads:
                        frame = Frame(FrameType.REQUEST, flags, next_id, payload)
                        frame.encode_into(buf)
                        if len(buf) >= _WRITE_CHUNK_BYTES:
                            started = True
                            self._sock.sendall(buf)
                            buf.clear()
                        if next_id != CONNECTION_ID:
                            next_id = (next_id + 1) & 0xFFFF
                    if buf:
                        started = True
                        self._sock.sendall(buf)
                except BaseException as exc:
                    # Before anyone else can write: a part of a frame may have been sent, for
                    # example if this was interrupted.
                    if started:
                        self._shut_down(str(exc) or "Write failed")
                    raise
        except BaseException:
            if not started:
                self._release(start_id)
            raise

    def _await_waiter(
        self, waiter: _PendingWaiter, timeout: float | None
    ) -> Frame:
        if timeout is None:
            waiter.event.wait()
        else:
            if not waiter.event.wait(timeout):
                self._shut_down(f"No reply within {timeout} seconds")
                raise OSError(f"No reply within {timeout} seconds")
        if waiter.error is not None:
            raise waiter.error
        if waiter.frame is None:
            raise OSError(self._close_reason or "Connection closed")
        return waiter.frame

    def _unwrap_frame(self, frame: Frame) -> Any:
        if frame.frame_type == FrameType.ERROR:
            raise decode_error(frame.payload)
        return cbor.decode(frame.payload)

    def _read_exact(self, n: int) -> bytes:
        buf = bytearray(n)
        view = memoryview(buf)
        read = 0
        while read < n:
            chunk = self._sock.recv_into(view[read:])
            if chunk == 0:
                raise ConnectionError("Connection closed by peer")
            read += chunk
        return bytes(buf)

    def _reader_loop(self) -> None:
        try:
            while True:
                header = self._read_exact(HEADER_SIZE)
                frame_type, flags, frame_id, payload_len = parse_header(header)
                payload = self._read_exact(payload_len) if payload_len else b""
                frame = Frame(frame_type, flags, frame_id, payload)

                if frame_type in (FrameType.RESPONSE, FrameType.ERROR):
                    if frame_id == CONNECTION_ID:
                        err = decode_error(payload)
                        self._shut_down(f"Server closed the connection: {err}")
                        return
                    self._deliver_reply(frame)
                elif frame_type == FrameType.PUSH:
                    self._deliver_push(frame)
                else:
                    raise ProtocolError("Unexpected Request frame from server")
        except BaseException as exc:
            self._shut_down(str(exc) or "Connection closed")

    def _deliver_reply(self, frame: Frame) -> None:
        with self._state_lock:
            waiter = self._pending.pop(frame.id, None)
            if waiter is not None:
                waiter.resolve(frame)
                return
            for idx, batch in enumerate(self._batches):
                if batch.covers(frame.id):
                    if batch.deliver(frame):
                        del self._batches[idx]
                    return

    def _deliver_push(self, frame: Frame) -> None:
        is_end = bool(frame.flags & FrameFlags.END_OF_STREAM)
        with self._state_lock:
            sub = self._subscriptions.get(frame.id)
            if is_end and sub is not None:
                sub._ended = True
                self._forget_if_ended(sub)
        if sub is None:
            return

        event = cbor.decode(frame.payload)
        delivered = sub._deliver(event)
        if is_end:
            sub._close()
        elif not delivered:
            # Unsubscribe off the reader thread to avoid self-deadlock.
            threading.Thread(
                target=self._safe_unsubscribe,
                args=(sub,),
                name="tremula-unsub",
                daemon=True,
            ).start()

    def _safe_unsubscribe(self, sub: Subscription) -> None:
        try:
            self.unsubscribe(sub)
        except Exception:
            pass

    def _shut_down(self, reason: str) -> None:
        with self._state_lock:
            if self._closed:
                return
            self._closed = True
            self._close_reason = reason
            err = OSError(reason)
            for waiter in self._pending.values():
                waiter.fail(err)
            self._pending.clear()
            for batch in self._batches:
                batch.fail(err)
            self._batches.clear()
            for sub in self._subscriptions.values():
                sub._close()
            self._subscriptions.clear()
        try:
            self._sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self._sock.close()
        except OSError:
            pass
