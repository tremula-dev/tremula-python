from __future__ import annotations

import struct
from dataclasses import dataclass
from enum import IntEnum, IntFlag
from typing import Any

from . import cbor
from .errors import ClientError, ProtocolError, error_from_code

WIRE_VERSION = 1
HEADER_SIZE = 8
MAX_PAYLOAD_BYTES = 67_108_864  # 64 MiB
CONNECTION_ID = 0

_HEADER_STRUCT = struct.Struct(">BBHI")


class FrameType(IntEnum):
    REQUEST = 1
    RESPONSE = 2
    ERROR = 3
    PUSH = 4


class FrameFlags(IntFlag):
    NONE = 0x00
    NO_REPLY = 0x01
    FORWARDED = 0x04
    END_OF_STREAM = 0x08


_ALLOWED_FLAGS: dict[FrameType, FrameFlags] = {
    FrameType.REQUEST: FrameFlags.NO_REPLY | FrameFlags.FORWARDED,
    FrameType.RESPONSE: FrameFlags.NONE,
    FrameType.ERROR: FrameFlags.NONE,
    FrameType.PUSH: FrameFlags.END_OF_STREAM,
}


def validate_header(
    frame_type: FrameType, flags: FrameFlags, frame_id: int, payload_len: int
) -> None:
    allowed = _ALLOWED_FLAGS[frame_type]
    if flags & ~allowed:
        raise ProtocolError(
            f"Flags 0x{int(flags):02x} are not allowed on frame type {frame_type.name}"
        )
    if frame_id < 0 or frame_id > 0xFFFF:
        raise ProtocolError(f"Frame id out of range: {frame_id}")
    if frame_type == FrameType.REQUEST:
        if flags & FrameFlags.NO_REPLY:
            if frame_id != CONNECTION_ID:
                raise ProtocolError("NO_REPLY requests must use id 0")
        else:
            if frame_id == CONNECTION_ID:
                raise ProtocolError("Requests without NO_REPLY must not use id 0")
    if payload_len < 0 or payload_len > MAX_PAYLOAD_BYTES:
        raise ProtocolError(
            f"Payload length {payload_len} exceeds limit ({MAX_PAYLOAD_BYTES})"
        )


def parse_header(header: bytes | memoryview) -> tuple[FrameType, FrameFlags, int, int]:
    """Parse and validate an 8-byte big-endian frame header."""
    if len(header) != HEADER_SIZE:
        raise ProtocolError(f"Expected {HEADER_SIZE}-byte header, got {len(header)}")

    ver_type, raw_flags, frame_id, payload_len = _HEADER_STRUCT.unpack(header)
    version = ver_type >> 4
    raw_type = ver_type & 0x0F

    if version != WIRE_VERSION:
        raise ProtocolError(f"Unsupported wire version: {version}")
    try:
        frame_type = FrameType(raw_type)
    except ValueError as exc:
        raise ProtocolError(f"Unknown frame type: {raw_type}") from exc

    flags = FrameFlags(raw_flags)
    validate_header(frame_type, flags, frame_id, payload_len)
    return frame_type, flags, frame_id, payload_len


@dataclass(slots=True)
class Frame:
    frame_type: FrameType
    flags: FrameFlags
    id: int
    payload: bytes

    def encode(self) -> bytes:
        validate_header(self.frame_type, self.flags, self.id, len(self.payload))
        ver_type = (WIRE_VERSION << 4) | int(self.frame_type)
        header = _HEADER_STRUCT.pack(
            ver_type, int(self.flags), self.id, len(self.payload)
        )
        return header + self.payload

    def encode_into(self, buf: bytearray) -> None:
        validate_header(self.frame_type, self.flags, self.id, len(self.payload))
        ver_type = (WIRE_VERSION << 4) | int(self.frame_type)
        buf.extend(
            _HEADER_STRUCT.pack(
                ver_type, int(self.flags), self.id, len(self.payload)
            )
        )
        buf.extend(self.payload)

    @classmethod
    def decode(cls, data: bytes | bytearray | memoryview) -> Frame:
        if len(data) < HEADER_SIZE:
            raise ProtocolError("Truncated frame header")
        view = memoryview(data)
        frame_type, flags, frame_id, payload_len = parse_header(view[:HEADER_SIZE])
        total = HEADER_SIZE + payload_len
        if len(view) < total:
            raise ProtocolError(
                f"Truncated frame payload: expected {payload_len}, got {len(view) - HEADER_SIZE}"
            )
        if len(view) > total:
            raise ProtocolError(
                f"Trailing bytes after frame ({len(view) - total} extra bytes)"
            )
        return cls(frame_type, flags, frame_id, bytes(view[HEADER_SIZE:total]))


@dataclass(slots=True)
class Request:
    op: str
    path: str | bytes | None = None
    value: Any = None
    opts: dict[str, Any] | None = None

    def to_list(self) -> list[Any]:
        """Serialize request to `[op, path?, value?, opts?]` omitting trailing nulls."""
        if self.opts is not None:
            return [self.op, self.path, self.value, self.opts]
        if self.value is not None:
            return [self.op, self.path, self.value]
        if self.path is not None:
            return [self.op, self.path]
        return [self.op]

    def encode_payload(self) -> bytes:
        return cbor.encode(self.to_list())

    def to_frame(
        self, frame_id: int, flags: FrameFlags = FrameFlags.NONE
    ) -> Frame:
        return Frame(FrameType.REQUEST, flags, frame_id, self.encode_payload())


def decode_error(payload: bytes) -> ClientError:
    """Decode an Error frame CBOR payload into a ClientError subclass."""
    decoded = cbor.decode(payload)
    if not isinstance(decoded, dict):
        raise ProtocolError(
            f"Error frame payload must be a map, got {type(decoded).__name__}"
        )
    code = decoded.get("code")
    message = decoded.get("message")
    if not isinstance(code, str) or not isinstance(message, str):
        raise ProtocolError("Error frame map must contain string 'code' and 'message'")
    return error_from_code(code, message)
