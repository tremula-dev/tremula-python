from __future__ import annotations

import datetime
import struct

import pytest

from tremula import (
    ClientError,
    Frame,
    FrameFlags,
    FrameType,
    ProtocolError,
    Request,
    TremulaSet,
    WrongTypeError,
    cbor,
)
from tremula.frame import decode_error


def _hex(s: str) -> bytes:
    return bytes.fromhex(s.replace(" ", ""))


class TestOfficialVectors:
    """All 14 normative wire-protocol hex test vectors."""

    def test_vector_01_request_ping(self) -> None:
        raw = _hex("11 00 0001 00000006 816470696e67")
        frame = Frame.decode(raw)
        assert frame.frame_type == FrameType.REQUEST
        assert frame.flags == FrameFlags.NONE
        assert frame.id == 1
        assert cbor.decode(frame.payload) == ["ping"]

        encoded = Request("ping").to_frame(1).encode()
        assert encoded == raw

    def test_vector_02_response_pong(self) -> None:
        raw = _hex("12 00 0001 00000005 64706f6e67")
        frame = Frame.decode(raw)
        assert frame.frame_type == FrameType.RESPONSE
        assert frame.flags == FrameFlags.NONE
        assert frame.id == 1
        assert cbor.decode(frame.payload) == "pong"

        encoded = Frame(FrameType.RESPONSE, FrameFlags.NONE, 1, cbor.encode("pong")).encode()
        assert encoded == raw

    def test_vector_03_request_get(self) -> None:
        raw = _hex(
            "11 00 0002 00000016 82636765747073657373696f6e732e73312e75736572"
        )
        frame = Frame.decode(raw)
        assert frame.frame_type == FrameType.REQUEST
        assert frame.id == 2
        assert cbor.decode(frame.payload) == ["get", "sessions.s1.user"]

        encoded = Request("get", "sessions.s1.user").to_frame(2).encode()
        assert encoded == raw

    def test_vector_04_request_set_with_ttl(self) -> None:
        raw = _hex(
            "11 00 0003 0000001f "
            "84637365746d73657373696f6e732e73312e6e05a16674746c5f6d7319ea60"
        )
        frame = Frame.decode(raw)
        assert frame.frame_type == FrameType.REQUEST
        assert frame.id == 3
        assert cbor.decode(frame.payload) == [
            "set",
            "sessions.s1.n",
            5,
            {"ttl_ms": 60000},
        ]

        encoded = (
            Request("set", "sessions.s1.n", 5, {"ttl_ms": 60000})
            .to_frame(3)
            .encode()
        )
        assert encoded == raw

    def test_vector_05_response_true(self) -> None:
        raw = _hex("12 00 0003 00000001 f5")
        frame = Frame.decode(raw)
        assert frame.frame_type == FrameType.RESPONSE
        assert frame.id == 3
        assert cbor.decode(frame.payload) is True

        encoded = Frame(FrameType.RESPONSE, FrameFlags.NONE, 3, cbor.encode(True)).encode()
        assert encoded == raw

    def test_vector_06_request_expire_null_value(self) -> None:
        raw = _hex(
            "11 00 0004 00000016 84666578706972656161f6a16674746c5f6d731903e8"
        )
        frame = Frame.decode(raw)
        assert frame.frame_type == FrameType.REQUEST
        assert frame.id == 4
        assert cbor.decode(frame.payload) == ["expire", "a", None, {"ttl_ms": 1000}]

        encoded = (
            Request("expire", "a", None, {"ttl_ms": 1000}).to_frame(4).encode()
        )
        assert encoded == raw

    def test_vector_07_request_no_reply(self) -> None:
        raw = _hex("11 01 0000 0000000b 8264696e63726468697473")
        frame = Frame.decode(raw)
        assert frame.frame_type == FrameType.REQUEST
        assert frame.flags == FrameFlags.NO_REPLY
        assert frame.id == 0
        assert cbor.decode(frame.payload) == ["incr", "hits"]

        encoded = (
            Request("incr", "hits").to_frame(0, FrameFlags.NO_REPLY).encode()
        )
        assert encoded == raw

    def test_vector_08_error_wrongtype(self) -> None:
        raw = _hex(
            "13 00 0005 00000023 "
            "a264636f64656957524f4e4754595045676d6573736167656a6e6f742061206c697374"
        )
        frame = Frame.decode(raw)
        assert frame.frame_type == FrameType.ERROR
        assert frame.id == 5
        err = decode_error(frame.payload)
        assert isinstance(err, WrongTypeError)
        assert isinstance(err, ClientError)
        assert err.code == "WRONGTYPE"
        assert err.detail == "not a list"

        encoded = Frame(
            FrameType.ERROR,
            FrameFlags.NONE,
            5,
            cbor.encode({"code": "WRONGTYPE", "message": "not a list"}),
        ).encode()
        assert encoded == raw

    def test_vector_09_request_watch(self) -> None:
        raw = _hex("11 00 0006 00000009 826577617463686161")
        frame = Frame.decode(raw)
        assert frame.frame_type == FrameType.REQUEST
        assert frame.id == 6
        assert cbor.decode(frame.payload) == ["watch", "a"]

        encoded = Request("watch", "a").to_frame(6).encode()
        assert encoded == raw

    def test_vector_10_response_watch_ack(self) -> None:
        raw = _hex("12 00 0006 00000008 a164706174686161")
        frame = Frame.decode(raw)
        assert frame.frame_type == FrameType.RESPONSE
        assert frame.id == 6
        assert cbor.decode(frame.payload) == {"path": "a"}

        encoded = Frame(
            FrameType.RESPONSE, FrameFlags.NONE, 6, cbor.encode({"path": "a"})
        ).encode()
        assert encoded == raw

    def test_vector_11_push_watch_change(self) -> None:
        raw = _hex(
            "14 00 0006 00000030 "
            "a5646b696e64657761746368656576656e74666368616e6765626f7063736574647061746863612e626576616c756501"
        )
        frame = Frame.decode(raw)
        assert frame.frame_type == FrameType.PUSH
        assert frame.flags == FrameFlags.NONE
        assert frame.id == 6
        expected = {
            "kind": "watch",
            "event": "change",
            "op": "set",
            "path": "a.b",
            "value": 1,
        }
        assert cbor.decode(frame.payload) == expected

        encoded = Frame(
            FrameType.PUSH, FrameFlags.NONE, 6, cbor.encode(expected)
        ).encode()
        assert encoded == raw

    def test_vector_12_push_end_of_stream(self) -> None:
        raw = _hex(
            "14 08 0006 0000002e "
            "a4646b696e64657761746368656576656e7466636c6f7365646470617468616166726561736f6e666c6167676564"
        )
        frame = Frame.decode(raw)
        assert frame.frame_type == FrameType.PUSH
        assert frame.flags == FrameFlags.END_OF_STREAM
        assert frame.id == 6
        expected = {
            "kind": "watch",
            "event": "closed",
            "path": "a",
            "reason": "lagged",
        }
        assert cbor.decode(frame.payload) == expected

        encoded = Frame(
            FrameType.PUSH, FrameFlags.END_OF_STREAM, 6, cbor.encode(expected)
        ).encode()
        assert encoded == raw

    def test_vector_13_response_set_tag_258(self) -> None:
        raw = _hex("12 00 0007 0000000f d90102826161fb3ff8000000000000")
        frame = Frame.decode(raw)
        assert frame.frame_type == FrameType.RESPONSE
        assert frame.id == 7
        val = cbor.decode(frame.payload)
        assert isinstance(val, set)
        assert val == {"a", 1.5}

        # Deterministic ordering via TremulaSet matches hex byte-for-byte
        encoded = Frame(
            FrameType.RESPONSE,
            FrameFlags.NONE,
            7,
            cbor.encode(TremulaSet(["a", 1.5])),
        ).encode()
        assert encoded == raw

        # Native Python set round-trips cleanly
        rt = cbor.decode(cbor.encode({"a", 1.5}))
        assert rt == {"a", 1.5}

    def test_vector_14_response_time_tag_0(self) -> None:
        raw = _hex(
            "12 00 0008 00000021 "
            "c0781e323032362d30312d30325430333a30343a30352e3030303030303030305a"
        )
        frame = Frame.decode(raw)
        assert frame.frame_type == FrameType.RESPONSE
        assert frame.id == 8
        expected_dt = datetime.datetime(
            2026, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc
        )
        decoded = cbor.decode(frame.payload)
        assert decoded == expected_dt
        assert decoded.tzinfo == datetime.timezone.utc

        encoded = Frame(
            FrameType.RESPONSE, FrameFlags.NONE, 8, cbor.encode(expected_dt)
        ).encode()
        assert encoded == raw


class TestCborEdgeCases:
    def test_int64_boundaries(self) -> None:
        for val in (0, 23, 24, 255, 256, 65535, 65536, (1 << 63) - 1, -1, -24, -25, -(1 << 63)):
            assert cbor.decode(cbor.encode(val)) == val

        with pytest.raises(ProtocolError):
            cbor.encode(1 << 63)
        with pytest.raises(ProtocolError):
            cbor.encode(-(1 << 63) - 1)
        # Unsigned uint64 > int64 max rejected on decode
        with pytest.raises(ProtocolError):
            cbor.decode(b"\x1b" + struct.pack(">Q", 1 << 63))

    def test_floats_half_single_double(self) -> None:
        # Half precision (0xf9) 1.5 = 0x3e00
        assert cbor.decode(b"\xf9\x3e\x00") == 1.5
        # Single precision (0xfa) 2.5
        assert cbor.decode(b"\xfa" + struct.pack(">f", 2.5)) == 2.5
        # Double precision (0xfb)
        assert cbor.decode(cbor.encode(3.141592653589793)) == 3.141592653589793

    def test_undefined_as_none(self) -> None:
        assert cbor.decode(b"\xf7") is None
        assert cbor.decode(b"\xf6") is None

    def test_tag_1_epoch_time(self) -> None:
        # Tag 1 wrapping integer epoch seconds
        raw_int = b"\xc1" + cbor.encode(1767323045)
        dt = cbor.decode(raw_int)
        assert dt == datetime.datetime(2026, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc)
        # Tag 1 wrapping float epoch seconds
        raw_flt = b"\xc1" + cbor.encode(1767323045.5)
        dt2 = cbor.decode(raw_flt)
        assert dt2 == datetime.datetime(
            2026, 1, 2, 3, 4, 5, 500000, tzinfo=datetime.timezone.utc
        )

    def test_unhashable_set_fallback(self) -> None:
        # Tag 258 containing maps falls back cleanly to TremulaSet
        payload = b"\xd9\x01\x02" + cbor.encode([{"a": 1}, {"b": 2}])
        decoded = cbor.decode(payload)
        assert isinstance(decoded, TremulaSet)
        assert len(decoded) == 2
        assert {"a": 1} in decoded
        assert cbor.encode(decoded) == payload

    def test_bytes_and_nested_structures(self) -> None:
        val = {
            "bin": b"\x50\x48\x00\x00\x00\x01",
            "bools": [True, False, None],
            "nested": {"k": "v"},
        }
        assert cbor.decode(cbor.encode(val)) == val

    def test_rejections(self) -> None:
        # Indefinite array
        with pytest.raises(ProtocolError):
            cbor.decode(b"\x9f\x01\xff")
        # Indefinite map
        with pytest.raises(ProtocolError):
            cbor.decode(b"\xbf\xff")
        # Trailing garbage
        with pytest.raises(ProtocolError):
            cbor.decode(b"\x01\x02")
        # Unsupported tag (tag 2 = bignum)
        with pytest.raises(ProtocolError):
            cbor.decode(b"\xc2\x41\x01")
        # Duplicate map keys
        with pytest.raises(ProtocolError):
            cbor.decode(b"\xa2\x61a\x01\x61a\x02")
        # Non-string map key
        with pytest.raises(ProtocolError):
            cbor.decode(b"\xa1\x01\x02")

    def test_frame_header_validation(self) -> None:
        # Request with id 0 without NO_REPLY
        with pytest.raises(ProtocolError):
            Frame(FrameType.REQUEST, FrameFlags.NONE, 0, b"\x81\x64ping").encode()
        # NO_REPLY with non-zero id
        with pytest.raises(ProtocolError):
            Frame(FrameType.REQUEST, FrameFlags.NO_REPLY, 1, b"\x81\x64ping").encode()
        # Disallowed flag on Response
        with pytest.raises(ProtocolError):
            Frame(FrameType.RESPONSE, FrameFlags.END_OF_STREAM, 1, b"\xf5").encode()
        # Wrong wire version
        with pytest.raises(ProtocolError):
            Frame.decode(_hex("22 00 0001 00000001 f5"))
