from __future__ import annotations

import threading
from dataclasses import dataclass

from .errors import ClientError, InvalidPathError

FNV_OFFSET_BASIS = 14695981039346656037  # 0xCBF29CE484222325
FNV_PRIME = 1099511628211  # 0x100000001B3
UINT64_MASK = 0xFFFFFFFFFFFFFFFF
DEFAULT_SLOTS = 256

_KEY_CHARS = frozenset(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-"
)


@dataclass(frozen=True, slots=True)
class RouteResult:
    slot: int | None
    owner_key: str | None

    @property
    def single_shard(self) -> bool:
        return self.slot is not None

    @classmethod
    def scatter(cls) -> RouteResult:
        return cls(slot=None, owner_key=None)


def extract_leading_keys(path: str) -> list[str]:
    """Extract leading simple key segments (`[A-Za-z0-9_-]+`) separated by `.`.

    Stops before `[`, `*`, `..`, `?`, or any non-key character.
    Returns an empty list for root `.` or empty paths.
    """
    n = len(path)
    if n == 0 or path == ".":
        return []

    keys: list[str] = []
    i = 0
    while i < n:
        start = i
        while i < n and path[i] in _KEY_CHARS:
            i += 1
        if i == start:
            break
        key = path[start:i]
        if i == n:
            keys.append(key)
            break
        ch = path[i]
        if ch == ".":
            keys.append(key)
            if i + 1 < n and path[i + 1] == ".":
                # Recursive descent `..` terminates leading simple keys.
                break
            i += 1
            if i == n:
                # Trailing dot
                break
        elif ch == "[":
            keys.append(key)
            break
        else:
            break
    return keys


def fnv1a_64_segments(segments: list[str], count: int) -> int:
    """Compute unsigned 64-bit FNV-1a over the first `count` keys joined by `0x00`."""
    h = FNV_OFFSET_BASIS
    for idx in range(count):
        if idx > 0:
            h = ((h ^ 0) * FNV_PRIME) & UINT64_MASK
        for b in segments[idx].encode("utf-8"):
            h = ((h ^ b) * FNV_PRIME) & UINT64_MASK
    return h


def fnv1a_64_bytes(data: bytes) -> int:
    """Compute unsigned 64-bit FNV-1a over raw bytes."""
    h = FNV_OFFSET_BASIS
    for b in data:
        h = ((h ^ b) * FNV_PRIME) & UINT64_MASK
    return h


class ShardRouter:
    """Routes Tremula paths to slots using FNV-1a 64-bit and configurable shard depths."""

    def __init__(
        self,
        slot_count: int = DEFAULT_SLOTS,
        default_depth: int = 1,
        rules: dict[str, int] | None = None,
    ) -> None:
        if slot_count < 1:
            raise ValueError("slot_count must be >= 1")
        if default_depth < 1:
            raise ValueError("default_depth must be >= 1")

        self.slot_count = slot_count
        self.default_depth = default_depth
        self._lock = threading.Lock()
        self._depth_rules: dict[tuple[str, ...], int] = {}
        self._rules_snapshot: list[tuple[tuple[str, ...], int]] = []
        if rules:
            for prefix, depth in rules.items():
                self.set_depth(prefix, depth)

    def _parse_rule(self, prefix: str, depth: int) -> tuple[str, ...]:
        if depth < 1:
            raise ClientError("ERR", "Shard depth must be >= 1")
        keys = extract_leading_keys(prefix)
        if not keys or ".".join(keys) != prefix:
            raise InvalidPathError(
                f"Shard rule prefix must consist of simple key segments: {prefix!r}"
            )
        if depth < len(keys):
            raise ClientError(
                "ERR",
                f"Shard depth ({depth}) cannot be smaller than prefix length ({len(keys)})",
            )
        return tuple(keys)

    def _rebuild_snapshot(self) -> None:
        snap = list(self._depth_rules.items())
        snap.sort(key=lambda item: len(item[0]), reverse=True)
        self._rules_snapshot = snap

    def set_depth(self, prefix: str, depth: int) -> None:
        keys = self._parse_rule(prefix, depth)
        with self._lock:
            self._depth_rules[keys] = depth
            self._rebuild_snapshot()

    def remove_depth(self, prefix: str) -> bool:
        keys = tuple(extract_leading_keys(prefix))
        with self._lock:
            removed = self._depth_rules.pop(keys, None) is not None
            if removed:
                self._rebuild_snapshot()
            return removed

    @property
    def rules(self) -> dict[str, int]:
        with self._lock:
            return {".".join(k): v for k, v in self._depth_rules.items()}

    def _depth_for(self, keys: list[str]) -> int:
        snap = self._rules_snapshot
        if not snap:
            return self.default_depth
        n = len(keys)
        for prefix_keys, depth in snap:
            plen = len(prefix_keys)
            if plen > n:
                continue
            if all(keys[i] == prefix_keys[i] for i in range(plen)):
                return depth
        return self.default_depth

    def route(self, path: str) -> RouteResult:
        """Route a path to its slot and ownership root, or scatter if above depth."""
        keys = extract_leading_keys(path)
        if not keys:
            return RouteResult.scatter()

        target_depth = self._depth_for(keys)
        if len(keys) < target_depth:
            return RouteResult.scatter()

        slot = fnv1a_64_segments(keys, target_depth) % self.slot_count
        owner_key = (
            keys[0] if target_depth == 1 else ".".join(keys[:target_depth])
        )
        return RouteResult(slot=slot, owner_key=owner_key)

    def slot_for(self, owner_key: str) -> int:
        """Compute slot directly from a dot-separated or raw ownership key."""
        return fnv1a_64_bytes(owner_key.encode("utf-8")) % self.slot_count
