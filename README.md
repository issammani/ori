# ori

[![CI](https://github.com/issammani/ori/actions/workflows/ci.yml/badge.svg)](https://github.com/issammani/ori/actions/workflows/ci.yml)

A minimal distributed key-value store written in Rust.

Ori partitions an in-memory keyspace into independent shards, distributes
them across nodes, and routes operations directly from clients to shard
owners.

## Architecture

![Ori architecture](docs/architecture.svg)

Keys are assigned to shards using deterministic hashing. A static cluster
configuration maps each shard to a node.

Each worker owns a set of shards and executes operations sequentially.
Workers do not share storage.

Clients maintain persistent TCP connections to destination nodes.
Distributed batches are partitioned by node and submitted before their
responses are collected. Nodes independently partition their requests
across local workers.

Messages are encoded using [Kata](https://github.com/issammani/kata).

## Usage

Add ori as a dependency:

```toml
[dependencies]
ori = { git = "https://github.com/issammani/ori", tag = "v0.2.0" }
```

### Local storage

```rust
use ori::Storage;

let mut storage = Storage::new();

storage.put("hello", "world");

assert_eq!(storage.get("hello"), Some(b"world".as_slice()));

storage.delete("hello");
```

### Standalone server

```sh
cargo run --release -- 127.0.0.1:7400
```

Alternatively, start a server programmatically:

```rust
use ori::Server;

Server::bind("127.0.0.1:7400")?.run()?;
```

Connect to the server:

```rust
use ori::Client;

let mut client = Client::connect("127.0.0.1:7400")?;

client.put("hello", "world")?;

assert_eq!(client.get("hello")?, Some(b"world".to_vec()));

client.delete("hello")?;
```

### Server configuration

```rust
use ori::Server;

Server::builder()
    .address("127.0.0.1:7400")
    .shards(256)
    .workers(8)
    .queue_capacity(64)
    .build()?
    .run()?;
```

By default, a standalone server uses 256 shards, one worker per
available logical CPU, and a queue capacity of 64.

### Cluster

Define a static cluster configuration:

```rust
use ori::ClusterConfig;

let cluster = ClusterConfig::builder()
    .shards(256)
    .node(0, "127.0.0.1:7400")
    .node(1, "127.0.0.1:7401")
    .build()?;
```

Start each node with the same configuration and its respective node ID:

```rust
use ori::Server;

Server::cluster(&cluster, 0)?.run()?;
```

Clients use the same API for standalone servers and clusters:

```rust
use ori::Client;

let mut client = Client::cluster(cluster);

client.put("hello", "world")?;
client.get("hello")?;
```

Cluster connections are established lazily. Operations are routed
directly to the node responsible for the key.

### Batch operations

```rust
use ori::Batch;

let batch = Batch::new()
    .put("hello", "world")
    .get("hello")
    .delete("hello");

for response in client.execute_batch(batch) {
    println!("{:?}", response?);
}
```

Batch responses preserve submission order. Operations targeting the
same key execute in order within a batch. Large batches are split into
bounded wire requests.

Batches are not atomic. Failed operations do not roll back successful
operations.

### Typed values

Values can be encoded and decoded using Kata. Add Kata as a dependency
to use its derive macros:

```toml
kata = { git = "https://github.com/issammani/kata", tag = "v0.2.0", features = ["derive"] }
```

```rust
use kata::{Encode, Decode};

#[derive(Debug, Encode, Decode)]
struct User {
    id: u64,
    name: String,
}

let user = User {
    id: 42,
    name: "Alice".into(),
};

client.put_encoded("user:42", &user)?;

let user = client.get_decoded::<User>("user:42")?;
```

Typed values are also supported in batches:

```rust
let batch = Batch::new()
    .put_encoded("counter", &42_u64)?
    .get("counter");

let responses = client.execute_batch(batch);

let value = responses[1].as_ref()?.decode_value::<u64>()?;
```

Serialization takes place entirely on the client. The server stores
encoded bytes without knowledge of application types or schemas.

### Client configuration

```rust
use std::time::Duration;

use ori::Client;

let mut client = Client::builder()
    .connect_timeout(Duration::from_secs(5))
    .request_timeout(Duration::from_secs(10))
    .connect("127.0.0.1:7400")?;
```

The same builder supports cluster connections through `.cluster(config)`.

Default timeouts are five seconds per connection attempt and thirty
seconds for socket reads and writes. These are socket-level timeouts,
not end-to-end request deadlines.

A connection failure may leave the execution status of a submitted
operation unknown. Operations are not automatically retried.

### Low-level API

Storage workers, shards and routing primitives are available through
`ori::engine`.

Wire messages and transport framing are available through
`ori::protocol` and `ori::frame`.

## Benchmarks

Apple M4 Pro, macOS 26.6.2, Rust 1.89.0.
128-byte values and approximately one million entries.

| Configuration | Throughput |
|---|---:|
| Raw storage GET | 14.52 Mops/s |
| Single worker, batch 1024 | 4.14 Mops/s |
| 8 workers, batch 256 | 23.95 Mops/s |
| Standalone TCP, 8 clients | 5.22 Mops/s |
| 2-node cluster, 8 clients | 6.17 Mops/s |
| 4-node cluster, 8 clients | 5.67 Mops/s |

Storage and worker results are from v0.1.0. Network results are from
v0.2.0.

Network benchmarks use loopback TCP, eight total storage workers,
and a batch size of 256 for concurrent clients. All nodes run on the
same machine.

Results are single-run measurements, not multi-machine scalability
benchmarks.

Run the benchmarks:

```sh
cargo bench --bench storage
cargo bench --bench worker
cargo bench --bench network
```

Recorded results are available in [benchmarks/](benchmarks/).

## Limitations

- In-memory storage only.
- Static cluster membership and shard ownership.
- No replication, persistence or automatic failover.
- No transactions or atomic batches.
- No authentication or transport encryption.
- No automatic reconnection or retries.
- Keys are limited to 255 bytes and values to 65,535 bytes.

Ori is experimental and intended for trusted networks.

## License

MIT