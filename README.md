# tremula-python

Official Python client for [Tremula](https://github.com/Qard/tremula) — zero runtime third-party dependencies (Python 3.10+ standard library only).

## Features

- **Native Binary CBOR Wire Protocol**: Self-contained restricted RFC 8949 CBOR encoder/decoder and 8-byte framed binary transport over TCP, TLS, or Unix domain sockets.
- **Multiplexed Thread-Safe `Client`**: Background reader thread demultiplexes out-of-order `Response`, `Error`, and `Push` frames by request ID, supporting concurrent requests, coalesced `pipeline()`, fire-and-forget `send_no_reply()`, prepared path handles (`prepare_path()`), and live subscriptions (`watch()`, `stream_follow()`, `live_query()`).
- **Topology-Aware `ClusterClient`**: Automatic `cluster.topology` discovery & refresh, FNV-1a 64-bit slot routing with configurable shard depths, 1500 ms read-your-writes stickiness, per-slot idempotent `write_id` retries across `TRYAGAIN` and node failures, and parallel multi-slot `pipeline()`.
- **Full Command Surface**: Tree operations, path queries/filters, atomic guarded batches, leases, lists, sets (CBOR Tag 258), sorted sets, streams & consumer groups, bloom filters, HyperLogLogs, time series, bitmaps, secondary indexes, and sharding/cluster admin.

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

Run unit and live integration tests (integration tests require a `tremula` binary via `TREMULA_BIN` or the local workspace build, and skip cleanly if unavailable):

```bash
PYTHONPATH=src pytest -v
```

## License

MIT — see [LICENSE](LICENSE).
