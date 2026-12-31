# tremula-python

Official Python client for [Tremula](https://github.com/Qard/tremula) — zero runtime third-party dependencies (Python 3.10+ standard library only).

## Features

- **Native Binary CBOR Wire Protocol**: Self-contained restricted RFC 8949 CBOR encoder/decoder and 8-byte framed binary transport over TCP, TLS, or Unix domain sockets.
- **Multiplexed Thread-Safe `Client`**: Background reader thread demultiplexes out-of-order `Response`, `Error`, and `Push` frames by request ID, supporting concurrent requests, coalesced `pipeline()`, fire-and-forget `send_no_reply()`, prepared path handles (`prepare_path()`), and live subscriptions (`watch()`, `stream_follow()`, `live_query()`).
- **Topology-Aware `ClusterClient`**: Automatic `cluster.topology` discovery & refresh, FNV-1a 64-bit slot routing with configurable shard depths, 1500 ms read-your-writes stickiness, per-slot idempotent `write_id` retries across `TRYAGAIN` and node failures, and parallel multi-slot `pipeline()`.
- **Full Command Surface**: Tree operations, path queries/filters, atomic guarded batches, leases, lists, sets (CBOR Tag 258), sorted sets, streams & consumer groups, bloom filters, HyperLogLogs, time series, bitmaps, secondary indexes, and sharding/cluster admin.
- **Idiomatic Python Object Mapping**: Zero-dependency bidirectional mapping for `@dataclass`, `typing` annotations, `Enum`, `TypedDict`, `datetime`, `bytes`, `set`, field renaming (`tremula_field(name=...)`), and transparent Pydantic v2 compatibility (`model_dump` / `model_validate`) across both `Client` and `ClusterClient`.

## Installation

```bash
pip install tremula
```

Or from source:

```bash
pip install -e .
```

## Quick Start

### Standalone Client

```python
from tremula import Client, Request

with Client("127.0.0.1", 7420) as client:
    assert client.ping() == "pong"

    client.set("users.42", {"name": "Ada", "role": "admin"}, ttl_s=60)
    print(client.get("users.42.name"))  # "Ada"

    # Filter queries
    client.set("cart", [
        {"sku": "book", "qty": 1},
        {"sku": "pen", "qty": 3},
    ])
    print(client.get("cart[?(@.qty > 1)].sku"))  # ["pen"]

    # Coalesced pipeline
    results = client.pipeline([
        Request("set", "counters.a", 10),
        Request("incr", "counters.a", 5),
        Request("get", "counters.a"),
    ])
    print(results)  # [True, 15, 15]

    # Prepared path handle ("PH")
    handle = client.prepare_path("users.42.name")
    print(client.get(handle))  # "Ada"
```

### Object Mapping (`dataclasses`, `Enum`, & Pydantic v2)

Both `Client` and `ClusterClient` support storing and hydrating typed Python objects directly — with zero runtime third-party dependencies:

```python
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from tremula import Client, tremula_field

class Role(Enum):
    ADMIN = "admin"
    USER = "user"

@dataclass
class Session:
    user_id: str = tremula_field(name="userId")
    role: Role = Role.USER
    views: int = 0
    tags: set[str] = field(default_factory=set)
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

with Client("127.0.0.1", 7420) as client:
    # Store a dataclass (or Pydantic v2 BaseModel) via set_model(), set(), or merge()
    client.set_model(
        "sessions.s1",
        Session(user_id="ada", role=Role.ADMIN, views=1, tags={"web"}),
        ttl_s=3600,
    )

    # Surgically mutate individual fields in-place on the server
    client.incr("sessions.s1.views")

    # Hydrate back into a typed instance (returns None if missing)
    session = client.get_as("sessions.s1", Session)
    assert session is not None
    print(session.user_id, session.role, session.views)  # ada Role.ADMIN 2
```

Use `to_value(obj)` and `from_value(raw, target_type)` directly for pipelines, batches, or custom types (`TypedDict`, `list[Model]`, `Optional[T]`, `Enum`, or Pydantic v2 models implementing `model_dump` / `model_validate`).

### Live Subscriptions

```python
from tremula import Client

with Client("127.0.0.1", 7420) as client:
    sub = client.watch("orders")
    client.set("orders.1", {"status": "paid"})

    event = sub.receive(timeout=2.0)
    print(event)
    # {'kind': 'watch', 'event': 'change', 'op': 'set', 'path': 'orders.1', 'value': {'status': 'paid'}}

    client.unsubscribe(sub)
```

### Topology-Aware Cluster Client

```python
from tremula import ClusterClient, Request

with ClusterClient(
    seeds=[("127.0.0.1", 7420), ("127.0.0.1", 7421), ("127.0.0.1", 7422)],
    token="my-secret-token",  # optional
    write_timeout=10.0,       # optional
) as cluster:
    # Routed directly to the primary of each slot with idempotent write_id retries
    cluster.set("sessions.s1.user", "ada", consistency="durable")
    cluster.set("sessions.s2.user", "grace", consistency="replicated")

    # Read-your-writes stickiness routes reads to primary for 1500 ms after writing
    print(cluster.get("sessions.s1.user"))  # "ada"

    # Multi-slot pipeline fans out in parallel across owning nodes
    vals = cluster.pipeline([
        Request("get", "sessions.s1.user"),
        Request("get", "sessions.s2.user"),
    ])
    print(vals)  # ["ada", "grace"]
```

### Identities, Methods and Plugins

On behalf of somebody who uses the application, for clusters with gates that decide about access:

```python
ada = client.with_identity({"user": 17})
ada.get("orders.1")  # raises ClientError with the code DENIED if that isn't for them
```

The identity can be anything that CBOR has, or that `to_value()` turns into it, and only the gates know what it means. A request without one is from the application itself, so `with_identity(None)` raises `ValueError`. The view uses the same connections, and has all operations, pipelines, and subscriptions, but it can't be closed.

Objects can have methods, whose errors have the code `REFUSED`:

```python
client.call_method("sales.shoes.reserve", {"quantity": 2})
```

Attaching such a gate, or another component, to objects on all nodes, while they are in use:

```python
order = client.plugin_put(Path("order.wasm").read_bytes())
client.plugin_attach("orders.*", "order", order, report=True)  # only counts what it would refuse
client.gate_check("orders")  # what it would refuse of what is there already
client.plugin_attach("orders.*", "order", report=False)  # raises if there is anything like that
client.plugin_roll_back("orders.*", "order")
```

`plugin_detach()`, `plugin_list()` and `plugin_prune()` do the rest. All of this works the same with `ClusterClient`.

### Error Hierarchy

```text
TremulaError
├── ClientError (code, detail)
│   ├── WrongTypeError      ("WRONGTYPE")
│   ├── InvalidPathError    ("INVALIDPATH")
│   └── OutOfMemoryError    ("OOM")
├── ProtocolError
└── NotSentError (also OSError)
```

## Development & Testing

Run unit and live integration tests (integration tests require a `tremula` binary via `TREMULA_BIN` or the local workspace build, and skip cleanly if unavailable). Those of gates and plugins need `TREMULA_BIN`, and use the components in `tests/fixtures`, which are from `spec/objects` of the server:

```bash
PYTHONPATH=src pytest -v
```

## License

MIT — see [LICENSE](LICENSE).
