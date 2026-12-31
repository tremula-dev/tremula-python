"""Idiomatic Python Object Mapping for Tremula.

Provides zero-dependency bidirectional conversion between Tremula CBOR values and
Python ``dataclasses``, ``typing`` annotations, ``Enum``, ``TypedDict``, and
duck-typed Pydantic v2 models (``model_dump`` / ``model_validate``).
"""

from __future__ import annotations

import collections.abc
import dataclasses
import datetime
import sys
import types
import typing
from collections.abc import Mapping
from enum import Enum
from typing import Any, Literal, TypeVar, overload

from . import cbor
from .cbor import TremulaSet
from .errors import ProtocolError

T = TypeVar("T")

_EXACT_PASSTHROUGH_TYPES = (bool, int, float, str, bytes, datetime.datetime)
_REQUIRED_ORIGIN = getattr(typing, "Required", None)
_NOT_REQUIRED_ORIGIN = getattr(typing, "NotRequired", None)
_WRAPPER_ORIGINS = tuple(
    o for o in (typing.Annotated, _REQUIRED_ORIGIN, _NOT_REQUIRED_ORIGIN) if o is not None
)


def tremula_field(
    name: str | None = None,
    *,
    omit_none: bool = False,
    skip: bool = False,
    default: Any = dataclasses.MISSING,
    default_factory: Any = dataclasses.MISSING,
    init: bool = True,
    repr: bool = True,
    hash: bool | None = None,
    compare: bool = True,
    metadata: Mapping[str, Any] | None = None,
    kw_only: Any = dataclasses.MISSING,
) -> Any:
    """Create a dataclass field with Tremula object-mapping metadata.

    Parameters
    ----------
    name:
        Optional wire key name stored in ``metadata["tremula_name"]``.
    omit_none:
        When ``True``, omit this field from the serialized map if its value is ``None``.
    skip:
        When ``True``, exclude this field from both serialization and deserialization.
    default, default_factory, init, repr, hash, compare, metadata, kw_only:
        Standard ``dataclasses.field`` arguments.
    """
    merged: dict[str, Any] = dict(metadata) if metadata is not None else {}
    if name is not None:
        merged["tremula_name"] = name
    if omit_none:
        merged["tremula_omit_none"] = True
    if skip:
        merged["tremula_skip"] = True

    kwargs: dict[str, Any] = {
        "init": init,
        "repr": repr,
        "hash": hash,
        "compare": compare,
        "metadata": merged or None,
    }
    if default is not dataclasses.MISSING:
        kwargs["default"] = default
    if default_factory is not dataclasses.MISSING:
        kwargs["default_factory"] = default_factory
    if kw_only is not dataclasses.MISSING:
        kwargs["kw_only"] = kw_only
    return dataclasses.field(**kwargs)


def _wire_name(field: dataclasses.Field[Any]) -> str:
    custom = field.metadata.get("tremula_name")
    if custom is not None:
        if not isinstance(custom, str):
            raise TypeError(
                f"tremula_name metadata for field {field.name!r} must be str, "
                f"got {type(custom).__name__}"
            )
        return custom
    return field.name


def to_value(obj: Any) -> Any:
    """Recursively convert a Python object into a CBOR-compatible Tremula value.

    Supports:
    - ``@dataclass`` instances (honoring ``metadata["tremula_name"]``,
      ``metadata["tremula_omit_none"]``, and ``metadata["tremula_skip"]``)
    - Pydantic v2 models (any object with a callable ``model_dump`` method)
    - ``Enum`` instances (converted to their ``.value``)
    - ``datetime.datetime`` (preserved natively for CBOR Tag 0) and ``datetime.date``
    - ``bytes`` / ``bytearray`` / ``memoryview``
    - ``set`` / ``frozenset`` / ``TremulaSet`` (preserved for CBOR Tag 258, falling
      back to ``TremulaSet`` when elements convert to unhashable values)
    - ``list`` / ``tuple`` and ``Mapping`` / ``dict``
    """
    if obj is None or type(obj) in _EXACT_PASSTHROUGH_TYPES:
        return obj

    if isinstance(obj, Enum):
        return to_value(obj.value)

    if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
        out: dict[str, Any] = {}
        for f in dataclasses.fields(obj):
            if f.metadata.get("tremula_skip"):
                continue
            val = getattr(obj, f.name)
            if val is None and f.metadata.get("tremula_omit_none"):
                continue
            out[_wire_name(f)] = to_value(val)
        return out

    if not isinstance(obj, type):
        model_dump = getattr(obj, "model_dump", None)
        if callable(model_dump):
            dumped = model_dump(by_alias=True)
            if dumped is obj:
                raise TypeError(
                    f"{type(obj).__name__}.model_dump() returned self"
                )
            return to_value(dumped)

    if isinstance(obj, Mapping):
        mapped: dict[Any, Any] = {}
        for k, v in obj.items():
            key = to_value(k) if isinstance(k, Enum) else k
            mapped[key] = to_value(v)
        return mapped

    if isinstance(obj, (list, tuple)):
        return [to_value(item) for item in obj]

    if isinstance(obj, (set, frozenset, TremulaSet)):
        items = [to_value(item) for item in obj]
        try:
            return set(items)
        except TypeError:
            return TremulaSet(items)

    if isinstance(obj, (bytearray, memoryview)):
        return bytes(obj)

    if isinstance(obj, datetime.datetime):
        return obj

    if isinstance(obj, datetime.date):
        return obj.isoformat()

    return obj


def _collect_caller_locals() -> dict[str, Any]:
    """Collect local namespaces from caller frames outside this module."""
    ns: dict[str, Any] = {}
    if not hasattr(sys, "_getframe"):
        return ns
    try:
        frame: types.FrameType | None = sys._getframe(1)
    except ValueError:
        return ns
    frames: list[types.FrameType] = []
    while frame is not None:
        if frame.f_globals.get("__name__") != __name__:
            frames.append(frame)
        frame = frame.f_back
    # Apply outermost -> innermost so closer scopes win
    for f in reversed(frames):
        ns.update(f.f_locals)
    return ns


def _resolve_type_hints(cls: type[Any]) -> dict[str, Any]:
    try:
        return typing.get_type_hints(cls)
    except NameError:
        localns = _collect_caller_locals()
        return typing.get_type_hints(cls, localns=localns)


def _hydrate_datetime(raw: Any) -> datetime.datetime:
    if isinstance(raw, datetime.datetime):
        return raw
    if isinstance(raw, str):
        try:
            return cbor._parse_rfc3339(raw)
        except ProtocolError:
            pass
        try:
            return datetime.datetime.fromisoformat(raw)
        except ValueError as exc:
            raise ValueError(f"Invalid datetime string: {raw!r}") from exc
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        return datetime.datetime.fromtimestamp(raw, tz=datetime.timezone.utc)
    raise TypeError(f"Expected datetime, got {type(raw).__name__}")


def _hydrate_date(raw: Any) -> datetime.date:
    if isinstance(raw, datetime.datetime):
        return raw.date()
    if isinstance(raw, datetime.date):
        return raw
    if isinstance(raw, str):
        return datetime.date.fromisoformat(raw)
    raise TypeError(f"Expected date, got {type(raw).__name__}")


def _hydrate_dataclass(raw: Any, cls: type[Any]) -> Any:
    if isinstance(raw, cls):
        return raw
    if not isinstance(raw, Mapping):
        raise TypeError(
            f"Expected mapping for dataclass {cls.__name__}, got {type(raw).__name__}"
        )
    hints = _resolve_type_hints(cls)
    kwargs: dict[str, Any] = {}
    for f in dataclasses.fields(cls):
        if not f.init or f.metadata.get("tremula_skip"):
            continue
        key = _wire_name(f)
        if key in raw:
            field_type = hints.get(f.name, Any)
            kwargs[f.name] = from_value(raw[key], field_type)
        elif (
            f.default is not dataclasses.MISSING
            or f.default_factory is not dataclasses.MISSING
        ):
            continue
        else:
            raise ValueError(
                f"Missing required field {key!r} for dataclass {cls.__name__}"
            )
    return cls(**kwargs)


def _hydrate_typeddict(raw: Any, cls: type[Any]) -> dict[str, Any]:
    if not isinstance(raw, Mapping):
        raise TypeError(
            f"Expected mapping for TypedDict {cls.__name__}, got {type(raw).__name__}"
        )
    hints = _resolve_type_hints(cls)
    required_keys: frozenset[str] = getattr(cls, "__required_keys__", frozenset())
    out: dict[str, Any] = {}
    for key, field_type in hints.items():
        if key in raw:
            out[key] = from_value(raw[key], field_type)
        elif key in required_keys:
            raise ValueError(
                f"Missing required key {key!r} for TypedDict {cls.__name__}"
            )
    return out


@overload
def from_value(raw: Any, target_type: type[T]) -> T: ...


@overload
def from_value(raw: Any, target_type: Any) -> Any: ...


def from_value(raw: Any, target_type: Any) -> Any:
    """Recursively hydrate a raw Tremula CBOR value into ``target_type``.

    Supports:
    - ``@dataclass`` classes (via ``typing.get_type_hints``, respecting
      ``tremula_name``, defaults, ``default_factory``, and ``tremula_skip``)
    - Pydantic v2 models (any class with a callable ``model_validate``)
    - ``TypedDict`` and ``Enum``
    - ``Optional[T]`` / ``T | None`` / ``Union[...]`` / ``Literal[...]`` / ``Annotated``
    - ``list[T]``, ``set[T]``, ``frozenset[T]``, ``tuple[...]``, ``dict[K, V]``
    - ``datetime.datetime``, ``datetime.date``, ``bytes``, ``bytearray``, scalars
    """
    if target_type is Any or target_type is object:
        return raw

    if target_type is None or target_type is type(None):
        if raw is None:
            return None
        raise TypeError(f"Expected None, got {type(raw).__name__}")

    if isinstance(target_type, typing.NewType):
        return from_value(raw, target_type.__supertype__)

    if isinstance(target_type, TypeVar):
        if target_type.__bound__ is not None:
            return from_value(raw, target_type.__bound__)
        return raw

    origin = typing.get_origin(target_type)
    args = typing.get_args(target_type)

    # Unwrap Annotated / Required / NotRequired
    if origin in _WRAPPER_ORIGINS and args:
        return from_value(raw, args[0])

    # Union / Optional / T | U
    if origin is typing.Union or origin is types.UnionType:
        if raw is None:
            if type(None) in args:
                return None
            raise TypeError(f"Expected {target_type}, got None")
        non_none = [a for a in args if a is not type(None)]
        if len(non_none) == 1:
            return from_value(raw, non_none[0])
        # Exact primitive type match first (e.g. bool before int)
        raw_type = type(raw)
        for branch in non_none:
            if branch is raw_type:
                return raw
        last_err: Exception | None = None
        for branch in non_none:
            try:
                return from_value(raw, branch)
            except (TypeError, ValueError) as exc:
                last_err = exc
        raise TypeError(
            f"Cannot convert value {raw!r} to {target_type}"
        ) from last_err

    # Literal[...]
    if origin is Literal:
        for allowed in args:
            if raw == allowed and type(raw) is type(allowed):
                return raw
        raise ValueError(f"Expected one of {args!r}, got {raw!r}")

    # Generic containers
    if origin in (list, collections.abc.Sequence, collections.abc.MutableSequence):
        if not isinstance(raw, (list, tuple, set, frozenset, TremulaSet)):
            raise TypeError(f"Expected sequence, got {type(raw).__name__}")
        elem_type = args[0] if args else Any
        return [from_value(item, elem_type) for item in raw]

    if origin in (
        set,
        frozenset,
        collections.abc.Set,
        collections.abc.MutableSet,
    ):
        if not isinstance(raw, (set, frozenset, TremulaSet, list, tuple)):
            raise TypeError(f"Expected set or sequence, got {type(raw).__name__}")
        elem_type = args[0] if args else Any
        hydrated = [from_value(item, elem_type) for item in raw]
        return frozenset(hydrated) if origin is frozenset else set(hydrated)

    if origin is tuple:
        if not isinstance(raw, (list, tuple)):
            raise TypeError(f"Expected tuple or list, got {type(raw).__name__}")
        if target_type is typing.Tuple:
            return tuple(raw)
        if not args or args == ((),):
            if len(raw) != 0:
                raise ValueError(f"Expected empty tuple, got {len(raw)} elements")
            return ()
        if len(args) == 2 and args[1] is Ellipsis:
            return tuple(from_value(item, args[0]) for item in raw)
        if len(raw) != len(args):
            raise ValueError(
                f"Expected tuple of length {len(args)}, got {len(raw)}"
            )
        return tuple(from_value(item, t) for item, t in zip(raw, args))

    if origin in (dict, collections.abc.Mapping, collections.abc.MutableMapping):
        if not isinstance(raw, Mapping):
            raise TypeError(f"Expected mapping, got {type(raw).__name__}")
        if len(args) == 2:
            k_type, v_type = args
            return {
                from_value(k, k_type): from_value(v, v_type)
                for k, v in raw.items()
            }
        return dict(raw)

    # Concrete class types
    if isinstance(target_type, type):
        # Dataclass
        if dataclasses.is_dataclass(target_type):
            return _hydrate_dataclass(raw, target_type)

        # Pydantic v2 (duck-typed via model_validate)
        model_validate = getattr(target_type, "model_validate", None)
        if callable(model_validate):
            return model_validate(raw)

        # TypedDict
        if typing.is_typeddict(target_type):
            return _hydrate_typeddict(raw, target_type)

        # Enum
        if issubclass(target_type, Enum):
            if isinstance(raw, target_type):
                return raw
            return target_type(raw)

        # Built-in & stdlib types
        if target_type is datetime.datetime:
            return _hydrate_datetime(raw)

        if target_type is datetime.date:
            return _hydrate_date(raw)

        if target_type is bytes:
            if isinstance(raw, bytes):
                return raw
            if isinstance(raw, (bytearray, memoryview)):
                return bytes(raw)
            raise TypeError(f"Expected bytes, got {type(raw).__name__}")

        if target_type is bytearray:
            if isinstance(raw, (bytes, bytearray, memoryview)):
                return bytearray(raw)
            raise TypeError(f"Expected bytes, got {type(raw).__name__}")

        if target_type is bool:
            if isinstance(raw, bool):
                return raw
            raise TypeError(f"Expected bool, got {type(raw).__name__}")

        if target_type is int:
            if isinstance(raw, int) and not isinstance(raw, bool):
                return raw
            raise TypeError(f"Expected int, got {type(raw).__name__}")

        if target_type is float:
            if isinstance(raw, (int, float)) and not isinstance(raw, bool):
                return float(raw)
            raise TypeError(f"Expected float, got {type(raw).__name__}")

        if target_type is str:
            if isinstance(raw, str):
                return raw
            raise TypeError(f"Expected str, got {type(raw).__name__}")

        if target_type is list:
            if not isinstance(raw, (list, tuple, set, frozenset, TremulaSet)):
                raise TypeError(f"Expected list, got {type(raw).__name__}")
            return list(raw)

        if target_type is tuple:
            if not isinstance(raw, (list, tuple)):
                raise TypeError(f"Expected tuple, got {type(raw).__name__}")
            return tuple(raw)

        if target_type is set:
            if not isinstance(raw, (set, frozenset, TremulaSet, list, tuple)):
                raise TypeError(f"Expected set, got {type(raw).__name__}")
            return set(raw)

        if target_type is frozenset:
            if not isinstance(raw, (set, frozenset, TremulaSet, list, tuple)):
                raise TypeError(f"Expected frozenset, got {type(raw).__name__}")
            return frozenset(raw)

        if target_type is dict:
            if not isinstance(raw, Mapping):
                raise TypeError(f"Expected dict, got {type(raw).__name__}")
            return dict(raw)

        if target_type is TremulaSet:
            if isinstance(raw, TremulaSet):
                return raw
            if isinstance(raw, (set, frozenset, list, tuple)):
                return TremulaSet(raw)
            raise TypeError(f"Expected TremulaSet, got {type(raw).__name__}")

        if isinstance(raw, target_type):
            return raw

    raise TypeError(f"Unsupported target type: {target_type!r}")
