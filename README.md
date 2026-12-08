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
ori = { git = "https://github.com/issammani/ori", tag = "v0.1.0" }
```

### Local storage

```rust
use ori::Storage;

let mut storage = Storage::new();

storage.put(b"hello".to_vec(), b"world".to_vec());

assert_eq!(storage.get(b"hello"), Some(b"world".as_slice()));

storage.delete(b"hello");
```

### Standalone server

```sh
cargo run --release -- 127.0.0.1:7400
```

Connect to the server:

```rust
use ori::Client;

let mut client = Client::connect("127.0.0.1:7400").unwrap();

client.put(b"hello", b"world").unwrap();

assert_eq!(
    client.get(b"hello").unwrap(),
    Some(b"world".to_vec())
);

client.delete(b"hello").unwrap();
```

### Cluster

Define a static cluster configuration:

```rust
use std::num::NonZeroU32;

use ori::{ClusterConfig, NodeConfig};

let cluster = ClusterConfig::balanced(
    NonZeroU32::new(256).unwrap(),
    vec![
        NodeConfig {
            id: 0,
            address: "127.0.0.1:7400".parse().unwrap(),
        },
        NodeConfig {
            id: 1,
            address: "127.0.0.1:7401".parse().unwrap(),
        },
    ],
)
.unwrap();
```

Start each node with the same configuration and its respective node ID:

```rust
use ori::Server;

let server = Server::bind_cluster(
    &cluster,
    0,
    NonZeroU32::new(4).unwrap(),
    64,
)
.unwrap();

server.run().unwrap();
```

Clients route operations directly to the owning node:

```rust
use ori::ClusterClient;

let mut client = ClusterClient::new(cluster);

client.put(b"hello", b"world").unwrap();
client.get(b"hello").unwrap();
```

### Batch operations

```rust
use ori::Operation;

let responses = client.execute_batch(&[
    Operation::Put {
        key: b"hello".to_vec(),
        value: b"world".to_vec(),
    },
    Operation::Get {
        key: b"hello".to_vec(),
    },
]);

for response in responses {
    println!("{:?}", response.unwrap());
}
```

Batch responses preserve submission order. Operations targeting the
same key execute in order within a batch. Batches are not atomic.

## Benchmarks

Apple M4 Pro, macOS 26.6.2, Rust 1.89.0.
128-byte values and approximately one million entries.

| Configuration | Throughput |
|---|---:|
| Raw storage GET | 14.52 Mops/s |
| Single worker, batch 1024 | 4.14 Mops/s |
| 8 workers, batch 256 | 23.95 Mops/s |
| Standalone TCP, 8 clients | 5.78 Mops/s |
| 2-node cluster, 8 clients | 6.18 Mops/s |
| 4-node cluster, 8 clients | 4.90 Mops/s |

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
- No automatic reconnection or request timeouts.

Ori is experimental and intended for trusted networks.

## License

MIT