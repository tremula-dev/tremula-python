from __future__ import annotations

import datetime
import re
import struct
from collections.abc import Iterable, Iterator
from typing import Any

from .errors import ProtocolError

INT64_MIN = -(1 << 63)
INT64_MAX = (1 << 63) - 1
MAX_DEPTH = 128

TAG_DATETIME_STR = 0
TAG_EPOCH_TIME = 1
TAG_SET = 258

_RFC3339_RE = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})[Tt ](\d{2}):(\d{2}):(\d{2})"
    r"(?:\.(\d+))?"
    r"([Zz]|([+-])(\d{2}):(\d{2}))$"
)


class TremulaSet:
    """Order-preserving set representation for CBOR Tag 258 values.

    Used automatically when decoding Tag 258 sets that contain unhashable members
    (such as dicts or lists), and can also be constructed explicitly when
    deterministic element ordering is desired during encoding.
    """

    def __init__(self, items: Iterable[Any] = ()) -> None:
        self._items: list[Any] = []
        for item in items:
            if item not in self._items:
                self._items.append(item)

    def __iter__(self) -> Iterator[Any]:
        return iter(self._items)

    def __len__(self) -> int:
        return len(self._items)

    def __contains__(self, item: object) -> bool:
        return item in self._items

    def __eq__(self, other: object) -> bool:
        if isinstance(other, TremulaSet):
            return len(self._items) == len(other._items) and all(
                x in other._items for x in self._items
            )
        if isinstance(other, (set, frozenset)):
            return len(self._items) == len(other) and all(
                x in other for x in self._items
            )
        return NotImplemented

    def __repr__(self) -> str:
        return f"TremulaSet({self._items!r})"

    def to_list(self) -> list[Any]:
        return list(self._items)


def _write_head(buf: bytearray, major: int, val: int) -> None:
    prefix = major << 5
    if val < 24:
        buf.append(prefix | val)
    elif val <= 0xFF:
        buf.append(prefix | 24)
        buf.append(val)
    elif val <= 0xFFFF:
        buf.append(prefix | 25)
        buf.extend(struct.pack(">H", val))
    elif val <= 0xFFFFFFFF:
        buf.append(prefix | 26)
        buf.extend(struct.pack(">I", val))
    elif val <= 0xFFFFFFFFFFFFFFFF:
        buf.append(prefix | 27)
        buf.extend(struct.pack(">Q", val))
    else:
        raise ProtocolError(f"CBOR integer argument out of range: {val}")


def _format_rfc3339_utc(dt: datetime.datetime) -> str:
    if dt.tzinfo is None:
        utc_dt = dt.replace(tzinfo=datetime.timezone.utc)
    else:
        utc_dt = dt.astimezone(datetime.timezone.utc)
    nanos = utc_dt.microsecond * 1000
    return (
        f"{utc_dt.year:04d}-{utc_dt.month:02d}-{utc_dt.day:02d}"
        f"T{utc_dt.hour:02d}:{utc_dt.minute:02d}:{utc_dt.second:02d}"
        f".{nanos:09d}Z"
    )


def _parse_rfc3339(text: str) -> datetime.datetime:
    match = _RFC3339_RE.match(text)
    if match is None:
        raise ProtocolError(f"Invalid RFC 3339 timestamp: {text!r}")

    year = int(match.group(1))
    month = int(match.group(2))
    day = int(match.group(3))
    hour = int(match.group(4))
    minute = int(match.group(5))
    second = int(match.group(6))
    frac = match.group(7)
    tz_part = match.group(8)

    if frac:
        microsecond = int((frac + "000000")[:6])
    else:
        microsecond = 0

    if tz_part in ("Z", "z"):
        tz = datetime.timezone.utc
    else:
        sign = 1 if match.group(9) == "+" else -1
        tz_hours = int(match.group(10))
        tz_minutes = int(match.group(11))
        if tz_hours > 23 or tz_minutes > 59:
            raise ProtocolError(f"Invalid RFC 3339 timezone offset: {text!r}")
        tz = datetime.timezone(
            datetime.timedelta(hours=sign * tz_hours, minutes=sign * tz_minutes)
        )

    try:
        dt = datetime.datetime(
            year, month, day, hour, minute, second, microsecond, tzinfo=tz
        )
    except ValueError as exc:
        raise ProtocolError(f"Invalid RFC 3339 timestamp {text!r}: {exc}") from exc

    return dt.astimezone(datetime.timezone.utc)


def encode_into(value: Any, buf: bytearray, depth: int = 0) -> None:
    """Encode a Python value into restricted RFC 8949 CBOR appended to `buf`."""
    if depth > MAX_DEPTH:
        raise ProtocolError(f"CBOR nesting depth exceeds maximum ({MAX_DEPTH})")

    if value is None:
        buf.append(0xF6)
    elif isinstance(value, bool):
        buf.append(0xF5 if value else 0xF4)
    elif isinstance(value, int):
        if value < INT64_MIN or value > INT64_MAX:
            raise ProtocolError(f"Integer out of signed 64-bit range: {value}")
        if value >= 0:
            _write_head(buf, 0, value)
        else:
            _write_head(buf, 1, -1 - value)
    elif isinstance(value, float):
        buf.append(0xFB)
        buf.extend(struct.pack(">d", value))
    elif isinstance(value, str):
        raw = value.encode("utf-8")
        _write_head(buf, 3, len(raw))
        buf.extend(raw)
    elif isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        _write_head(buf, 2, len(raw))
        buf.extend(raw)
    elif isinstance(value, (list, tuple)):
        _write_head(buf, 4, len(value))
        next_depth = depth + 1
        for item in value:
            encode_into(item, buf, next_depth)
    elif isinstance(value, dict):
        _write_head(buf, 5, len(value))
        next_depth = depth + 1
        for key, item in value.items():
            if not isinstance(key, str):
                raise ProtocolError(
                    f"CBOR map keys must be strings, got {type(key).__name__}"
                )
            raw_key = key.encode("utf-8")
            _write_head(buf, 3, len(raw_key))
            buf.extend(raw_key)
            encode_into(item, buf, next_depth)
    elif isinstance(value, (set, frozenset, TremulaSet)):
        _write_head(buf, 6, TAG_SET)
        items = value.to_list() if isinstance(value, TremulaSet) else list(value)
        _write_head(buf, 4, len(items))
        next_depth = depth + 1
        for item in items:
            encode_into(item, buf, next_depth)
    elif isinstance(value, datetime.datetime):
        _write_head(buf, 6, TAG_DATETIME_STR)
        raw_ts = _format_rfc3339_utc(value).encode("utf-8")
        _write_head(buf, 3, len(raw_ts))
        buf.extend(raw_ts)
    else:
        raise ProtocolError(f"Unsupported CBOR type: {type(value).__name__}")


def encode(value: Any) -> bytes:
    """Encode a Python value to restricted RFC 8949 CBOR bytes."""
    buf = bytearray()
    encode_into(value, buf)
    return bytes(buf)


class _Decoder:
    __slots__ = ("_data", "_len", "_pos")

    def __init__(self, data: bytes | bytearray | memoryview) -> None:
        self._data = memoryview(data)
        self._len = len(self._data)
        self._pos = 0

    def _read_byte(self) -> int:
        if self._pos >= self._len:
            raise ProtocolError("Unexpected end of CBOR payload")
        b = self._data[self._pos]
        self._pos += 1
        return b

    def _read_bytes(self, n: int) -> bytes:
        end = self._pos + n
        if end > self._len:
            raise ProtocolError("Unexpected end of CBOR payload")
        out = bytes(self._data[self._pos : end])
        self._pos = end
        return out

    def _read_uint(self, ai: int) -> int:
        if ai < 24:
            return ai
        if ai == 24:
            return self._read_byte()
        if ai == 25:
            return struct.unpack(">H", self._read_bytes(2))[0]
        if ai == 26:
            return struct.unpack(">I", self._read_bytes(4))[0]
        if ai == 27:
            return struct.unpack(">Q", self._read_bytes(8))[0]
        if ai == 31:
            raise ProtocolError("Indefinite-length CBOR items are not supported")
        raise ProtocolError(f"Invalid CBOR additional info: {ai}")

    def decode_value(self, depth: int = 0) -> Any:
        if depth > MAX_DEPTH:
            raise ProtocolError(f"CBOR nesting depth exceeds maximum ({MAX_DEPTH})")

        initial = self._read_byte()
        major = initial >> 5
        ai = initial & 0x1F

        if major == 0:
            val = self._read_uint(ai)
            if val > INT64_MAX:
                raise ProtocolError(f"Unsigned integer exceeds int64 max: {val}")
            return val

        if major == 1:
            arg = self._read_uint(ai)
            if arg > INT64_MAX:
                raise ProtocolError(f"Negative integer below int64 min: {-1 - arg}")
            return -1 - arg

        if major == 2:
            length = self._read_uint(ai)
            return self._read_bytes(length)

        if major == 3:
            length = self._read_uint(ai)
            raw = self._read_bytes(length)
            try:
                return raw.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise ProtocolError(f"Invalid UTF-8 in CBOR text string: {exc}") from exc

        if major == 4:
            length = self._read_uint(ai)
            next_depth = depth + 1
            return [self.decode_value(next_depth) for _ in range(length)]

        if major == 5:
            length = self._read_uint(ai)
            next_depth = depth + 1
            result: dict[str, Any] = {}
            for _ in range(length):
                key = self.decode_value(next_depth)
                if not isinstance(key, str):
                    raise ProtocolError(
                        f"CBOR map keys must be text strings, got {type(key).__name__}"
                    )
                if key in result:
                    raise ProtocolError(f"Duplicate CBOR map key: {key!r}")
                result[key] = self.decode_value(next_depth)
            return result

        if major == 6:
            tag = self._read_uint(ai)
            next_depth = depth + 1
            if tag == TAG_DATETIME_STR:
                inner = self.decode_value(next_depth)
                if not isinstance(inner, str):
                    raise ProtocolError("CBOR tag 0 requires a text string")
                return _parse_rfc3339(inner)
            if tag == TAG_EPOCH_TIME:
                inner = self.decode_value(next_depth)
                if isinstance(inner, bool) or not isinstance(inner, (int, float)):
                    raise ProtocolError("CBOR tag 1 requires an int or float")
                try:
                    return datetime.datetime.fromtimestamp(
                        inner, tz=datetime.timezone.utc
                    )
                except (OverflowError, OSError, ValueError) as exc:
                    raise ProtocolError(f"Invalid epoch timestamp {inner!r}: {exc}") from exc
            if tag == TAG_SET:
                inner = self.decode_value(next_depth)
                if not isinstance(inner, list):
                    raise ProtocolError("CBOR tag 258 requires an array")
                try:
                    return set(inner)
                except TypeError:
                    return TremulaSet(inner)
            raise ProtocolError(f"Unsupported CBOR tag: {tag}")

        # major == 7 (simple values and floats)
        if ai == 20:
            return False
        if ai == 21:
            return True
        if ai in (22, 23):
            return None
        if ai == 25:
            return struct.unpack(">e", self._read_bytes(2))[0]
        if ai == 26:
            return struct.unpack(">f", self._read_bytes(4))[0]
        if ai == 27:
            return struct.unpack(">d", self._read_bytes(8))[0]
        raise ProtocolError(f"Unsupported CBOR simple value / float: ai={ai}")

    def ensure_eof(self) -> None:
        if self._pos != self._len:
            raise ProtocolError(
                f"Trailing bytes after CBOR payload ({self._len - self._pos} extra bytes)"
            )


def decode(data: bytes | bytearray | memoryview) -> Any:
    """Decode restricted RFC 8949 CBOR bytes into a Python value."""
    decoder = _Decoder(data)
    value = decoder.decode_value()
    decoder.ensure_eof()
    return value
