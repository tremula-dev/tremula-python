from __future__ import annotations

import datetime
from dataclasses import dataclass, field
from enum import Enum, IntEnum
from typing import Annotated, Any, Literal, NewType, Optional, TypedDict

import pytest

from tremula import (
    TremulaSet,
    cbor,
    from_value,
    to_value,
    tremula_field,
)

UserId = NewType("UserId", str)


class Role(Enum):
    ADMIN = "admin"
    MEMBER = "member"
    GUEST = "guest"


class Priority(IntEnum):
    LOW = 1
    HIGH = 2


@dataclass(frozen=True)
class Address:
    city: str
    postal_code: str = tremula_field(name="postalCode")


@dataclass
class LineItem:
    sku: str
    qty: int = 1
    price: float = 0.0


@dataclass
class UserProfile:
    id: UserId
    display_name: str = field(metadata={"tremula_name": "displayName"})
    role: Role
    priority: Priority = Priority.LOW
    bio: Optional[str] = None
    nickname: str | None = tremula_field(default=None, omit_none=True)
    tags: set[str] = field(default_factory=set)
    items: list[LineItem] = field(default_factory=list)
    address: Address | None = None
    created_at: datetime.datetime = field(
        default_factory=lambda: datetime.datetime(
            2026, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc
        )
    )
    avatar: bytes = b""
    coords: tuple[float, float] = (0.0, 0.0)
    scores: dict[str, int] = field(default_factory=dict)
    internal_cache: str = tremula_field(default="ephemeral", skip=True)


@dataclass
class TreeNode:
    label: str
    children: list[TreeNode] = field(default_factory=list)


class SessionMeta(TypedDict):
    ip: str
    role: Role


class PartialMeta(TypedDict, total=False):
    ip: str
    note: str


class DuckPydanticModel:
    """Mimics a Pydantic v2 BaseModel via model_dump / model_validate."""

    def __init__(self, *, user_name: str, role: Role, count: int = 0) -> None:
        self.user_name = user_name
        self.role = role
        self.count = count

    def model_dump(self, *, by_alias: bool = False) -> dict[str, Any]:
        key = "userName" if by_alias else "user_name"
        return {key: self.user_name, "role": self.role, "count": self.count}

    @classmethod
    def model_validate(cls, data: Any) -> DuckPydanticModel:
        if not isinstance(data, dict):
            raise TypeError("Expected dict")
        name = data.get("userName", data.get("user_name"))
        if not isinstance(name, str):
            raise ValueError("Missing userName")
        return cls(
            user_name=name,
            role=Role(data["role"]),
            count=int(data.get("count", 0)),
        )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, DuckPydanticModel):
            return NotImplemented
        return (
            self.user_name == other.user_name
            and self.role == other.role
            and self.count == other.count
        )


def test_dataclass_roundtrip_and_cbor_encoding() -> None:
    ts = datetime.datetime(2026, 6, 15, 12, 30, 45, 123456, tzinfo=datetime.timezone.utc)
    profile = UserProfile(
        id=UserId("u-42"),
        display_name="Ada Lovelace",
        role=Role.ADMIN,
        priority=Priority.HIGH,
        bio="Mathematician",
        nickname=None,  # omit_none=True -> excluded on wire
        tags={"math", "engines"},
        items=[LineItem(sku="gear", qty=3, price=12.5), LineItem(sku="oil")],
        address=Address(city="London", postal_code="SW1A"),
        created_at=ts,
        avatar=b"\x89PNG\r\n",
        coords=(51.5074, -0.1278),
        scores={"chess": 2400, "logic": 9999},
        internal_cache="do-not-serialize",
    )

    wire = to_value(profile)
    assert wire["id"] == "u-42"
    assert wire["displayName"] == "Ada Lovelace"
    assert "display_name" not in wire
    assert wire["role"] == "admin"
    assert type(wire["role"]) is str
    assert wire["priority"] == 2
    assert type(wire["priority"]) is int
    assert "nickname" not in wire
    assert "internal_cache" not in wire
    assert wire["address"] == {"city": "London", "postalCode": "SW1A"}
    assert wire["tags"] == {"math", "engines"}
    assert wire["items"] == [
        {"sku": "gear", "qty": 3, "price": 12.5},
        {"sku": "oil", "qty": 1, "price": 0.0},
    ]
    assert wire["avatar"] == b"\x89PNG\r\n"
    assert wire["coords"] == [51.5074, -0.1278]

    # Full CBOR encode -> decode -> hydrate round-trip
    raw = cbor.decode(cbor.encode(wire))
    hydrated = from_value(raw, UserProfile)
    assert hydrated.id == "u-42"
    assert hydrated.display_name == "Ada Lovelace"
    assert hydrated.role is Role.ADMIN
    assert hydrated.priority is Priority.HIGH
    assert hydrated.bio == "Mathematician"
    assert hydrated.nickname is None
    assert hydrated.tags == {"math", "engines"}
    assert hydrated.items == [
        LineItem(sku="gear", qty=3, price=12.5),
        LineItem(sku="oil", qty=1, price=0.0),
    ]
    assert hydrated.address == Address(city="London", postal_code="SW1A")
    assert hydrated.created_at == ts
    assert hydrated.avatar == b"\x89PNG\r\n"
    assert hydrated.coords == (51.5074, -0.1278)
    assert hydrated.scores == {"chess": 2400, "logic": 9999}
    # Skipped field gets its default on hydration
    assert hydrated.internal_cache == "ephemeral"


def test_defaults_and_extra_fields_ignored() -> None:
    raw = {
        "id": "u-1",
        "displayName": "Grace",
        "role": "member",
        "unknownExtra": "ignored",
    }
    hydrated = from_value(raw, UserProfile)
    assert hydrated.display_name == "Grace"
    assert hydrated.role is Role.MEMBER
    assert hydrated.priority is Priority.LOW
    assert hydrated.bio is None
    assert hydrated.tags == set()
    assert hydrated.items == []
    assert hydrated.address is None
    assert hydrated.avatar == b""
    assert hydrated.coords == (0.0, 0.0)
    assert hydrated.scores == {}


def test_recursive_and_local_dataclasses() -> None:
    tree = TreeNode("root", [TreeNode("a"), TreeNode("b", [TreeNode("b1")])])
    wire = to_value(tree)
    assert wire == {
        "label": "root",
        "children": [
            {"label": "a", "children": []},
            {"label": "b", "children": [{"label": "b1", "children": []}]},
        ],
    }
    assert from_value(wire, TreeNode) == tree

    # Local dataclass defined inside a function with `from __future__ import annotations`
    @dataclass
    class LocalChild:
        code: int

    @dataclass
    class LocalParent:
        name: str
        kids: list[LocalChild]

    p = LocalParent("p", [LocalChild(1), LocalChild(2)])
    assert from_value(to_value(p), LocalParent) == p


def test_sets_tuples_dicts_and_unhashable_set_elements() -> None:
    # Set of frozen dataclasses -> TremulaSet for CBOR Tag 258 -> hydrated back to set[Address]
    addrs = {Address("Toronto", "M5V"), Address("Ottawa", "K1A")}
    wire_set = to_value(addrs)
    assert isinstance(wire_set, TremulaSet)
    decoded = cbor.decode(cbor.encode(wire_set))
    assert isinstance(decoded, TremulaSet)
    assert from_value(decoded, set[Address]) == addrs

    # frozenset of Enums
    roles = frozenset({Role.ADMIN, Role.GUEST})
    assert to_value(roles) == {"admin", "guest"}
    assert from_value({"admin", "guest"}, frozenset[Role]) == roles
    assert from_value(["admin", "guest"], set[Role]) == {Role.ADMIN, Role.GUEST}

    # Variable-length, fixed-length, and empty tuples
    assert from_value([1, 2, 3], tuple[int, ...]) == (1, 2, 3)
    assert from_value(["ok", 42], tuple[str, int]) == ("ok", 42)
    assert from_value([], tuple[()]) == ()
    with pytest.raises(ValueError):
        from_value([1], tuple[()])
    with pytest.raises(ValueError):
        from_value([1, 2, 3], tuple[int, int])

    # Dict with nested dataclass and Enum keys
    mapping = {Role.ADMIN: LineItem("x", 2, 5.0)}
    wire_map = to_value(mapping)
    assert wire_map == {"admin": {"sku": "x", "qty": 2, "price": 5.0}}
    assert from_value(wire_map, dict[Role, LineItem]) == mapping


def test_enums_typeddict_literal_annotated_unions() -> None:
    # Direct Enum
    assert to_value(Role.ADMIN) == "admin"
    assert from_value("admin", Role) is Role.ADMIN
    assert from_value(2, Priority) is Priority.HIGH

    # TypedDict
    meta = from_value({"ip": "127.0.0.1", "role": "admin", "extra": 1}, SessionMeta)
    assert meta == {"ip": "127.0.0.1", "role": Role.ADMIN}
    with pytest.raises(ValueError):
        from_value({"ip": "127.0.0.1"}, SessionMeta)

    assert from_value({"note": "hi"}, PartialMeta) == {"note": "hi"}

    # Literal & Annotated
    assert from_value("fast", Literal["fast", "safe"]) == "fast"
    with pytest.raises(ValueError):
        from_value("slow", Literal["fast", "safe"])
    assert from_value("admin", Annotated[Role, "meta"]) is Role.ADMIN

    # Unions (bool before int, Optional, multi-type)
    assert from_value(None, Optional[int]) is None
    assert from_value(None, str | None) is None
    assert from_value(True, int | bool) is True
    assert from_value(42, str | int) == 42
    assert from_value("admin", int | Role) is Role.ADMIN
    with pytest.raises(TypeError):
        from_value(None, int | str)


def test_datetime_date_and_bytes_conversions() -> None:
    ts = datetime.datetime(2026, 3, 20, 8, 15, 0, tzinfo=datetime.timezone.utc)
    assert from_value(ts, datetime.datetime) == ts
    assert from_value("2026-03-20T08:15:00Z", datetime.datetime) == ts
    assert from_value(ts.timestamp(), datetime.datetime) == ts

    d = datetime.date(2026, 3, 20)
    assert to_value(d) == "2026-03-20"
    assert from_value("2026-03-20", datetime.date) == d
    assert from_value(ts, datetime.date) == d

    assert to_value(bytearray(b"abc")) == b"abc"
    assert to_value(memoryview(b"xyz")) == b"xyz"
    assert from_value(bytearray(b"abc"), bytes) == b"abc"
    assert from_value(b"abc", bytearray) == bytearray(b"abc")


def test_pydantic_v2_duck_typing() -> None:
    model = DuckPydanticModel(user_name="ada", role=Role.ADMIN, count=7)
    wire = to_value(model)
    assert wire == {"userName": "ada", "role": "admin", "count": 7}

    raw = cbor.decode(cbor.encode(wire))
    hydrated = from_value(raw, DuckPydanticModel)
    assert hydrated == model

    # Nested inside a dataclass and list
    @dataclass
    class Envelope:
        primary: DuckPydanticModel
        others: list[DuckPydanticModel]

    env = Envelope(
        primary=model,
        others=[DuckPydanticModel(user_name="grace", role=Role.MEMBER, count=2)],
    )
    env_wire = to_value(env)
    assert env_wire == {
        "primary": {"userName": "ada", "role": "admin", "count": 7},
        "others": [{"userName": "grace", "role": "member", "count": 2}],
    }
    assert from_value(env_wire, Envelope) == env


def test_validation_errors() -> None:
    with pytest.raises(ValueError, match="Missing required field"):
        from_value({"id": "u-1"}, UserProfile)

    with pytest.raises(TypeError, match="Expected mapping"):
        from_value("not-a-dict", Address)

    with pytest.raises(ValueError):
        from_value("superadmin", Role)

    with pytest.raises(TypeError):
        from_value(True, int)

    with pytest.raises(TypeError):
        from_value("nope", list[int])

    # int accepted for float field (common in CBOR/JSON)
    assert from_value(5, float) == 5.0
    assert isinstance(from_value(5, float), float)
