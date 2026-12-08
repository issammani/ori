use std::hint::black_box;
use std::net::TcpListener;
use std::num::NonZeroU32;
use std::sync::Barrier;
use std::thread;
use std::time::{Duration, Instant};

use ori::{Client, ClusterClient, ClusterConfig, NodeConfig, Operation, Response, Server};

const ENTRIES: usize = 1_048_576;
const VALUE_SIZE: usize = 128;
const SHARD_COUNT: u32 = 256;
const QUEUE_CAPACITY: usize = 64;
const WORKERS: u32 = 8;
const BATCH_SIZES: &[usize] = &[1, 16, 64, 256, 1024];

fn main() {
    println!("Ori: Network execution");
    println!("Entries: {ENTRIES}");
    println!("Value size: {VALUE_SIZE} bytes");
    println!("Transport: loopback TCP");
    println!();

    let operations = read_operations();

    benchmark_standalone(&operations);
    benchmark_cluster(&operations);
}

/// Generates a fixed workload shared by all configurations.
fn read_operations() -> Vec<Operation> {
    (0..ENTRIES)
        .map(|index| Operation::Get { key: key(index) })
        .collect()
}

fn key(index: usize) -> Vec<u8> {
    (index as u64).to_be_bytes().to_vec()
}

/// Starts a standalone server and populates its storage.
fn benchmark_standalone(operations: &[Operation]) {
    let server = Server::builder()
        .address("127.0.0.1:0")
        .shards(SHARD_COUNT)
        .workers(WORKERS)
        .queue_capacity(QUEUE_CAPACITY)
        .build()
        .unwrap();

    let address = server.local_addr().unwrap();

    thread::spawn(move || {
        server.run().unwrap();
    });

    let mut client = Client::connect(address).unwrap();

    populate(|operations| {
        let responses = client.execute_batch(operations).unwrap();

        for response in responses {
            assert_eq!(response.unwrap(), Response::Stored);
        }
    });

    client.get(key(0)).unwrap();

    let start = Instant::now();

    for operation in operations {
        black_box(client.execute(operation).unwrap());
    }

    report("standalone/single", ENTRIES, start.elapsed());

    for &size in BATCH_SIZES {
        let start = Instant::now();

        for batch in operations.chunks(size) {
            let responses = client.execute_batch(batch).unwrap();

            for response in responses {
                black_box(response.unwrap());
            }
        }

        report(
            &format!("standalone/batch/{size}"),
            ENTRIES,
            start.elapsed(),
        );
    }

    for clients in [1, 2, 4, 8] {
        let elapsed = concurrent(
            operations,
            clients,
            256,
            || Client::connect(address).unwrap(),
            |client, operations| {
                let responses = client.execute_batch(operations).unwrap();

                for response in responses {
                    black_box(response.unwrap());
                }
            },
        );

        report(
            &format!("standalone/clients/{clients}/batch/256"),
            ENTRIES,
            elapsed,
        );
    }

    println!();
}

/// Starts clusters with a fixed total worker count.
///
/// Keeping the worker count constant isolates the additional
/// cost of distributing execution across network endpoints.
fn benchmark_cluster(operations: &[Operation]) {
    for node_count in [2, 4] {
        let cluster = start_cluster(node_count);

        let mut client = ClusterClient::new(cluster.clone());

        populate(|operations| {
            for response in client.execute_batch(operations) {
                assert_eq!(response.unwrap(), Response::Stored);
            }
        });

        for &size in BATCH_SIZES {
            let start = Instant::now();

            for batch in operations.chunks(size) {
                for response in client.execute_batch(batch) {
                    black_box(response.unwrap());
                }
            }

            report(
                &format!("cluster/{node_count}/batch/{size}"),
                ENTRIES,
                start.elapsed(),
            );
        }

        for clients in [1, 2, 4, 8] {
            let elapsed = concurrent(
                operations,
                clients,
                256,
                || ClusterClient::new(cluster.clone()),
                |client, operations| {
                    for response in client.execute_batch(operations) {
                        black_box(response.unwrap());
                    }
                },
            );

            report(
                &format!("cluster/{node_count}/clients/{clients}/batch/256"),
                ENTRIES,
                elapsed,
            );
        }

        println!();
    }
}

/// Starts a local cluster using independently bound TCP endpoints.
fn start_cluster(node_count: u32) -> ClusterConfig {
    let listeners: Vec<_> = (0..node_count)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();

    let nodes = listeners
        .iter()
        .enumerate()
        .map(|(index, listener)| NodeConfig {
            id: index as u32,
            address: listener.local_addr().unwrap(),
        })
        .collect();

    let cluster = ClusterConfig::balanced(NonZeroU32::new(SHARD_COUNT).unwrap(), nodes).unwrap();

    // Release the reserved addresses before binding ori servers.
    drop(listeners);

    let workers = WORKERS / node_count;

    for id in 0..node_count {
        let server = Server::builder()
            .cluster(&cluster, id)
            .workers(workers)
            .queue_capacity(QUEUE_CAPACITY)
            .build()
            .unwrap();

        thread::spawn(move || {
            server.run().unwrap();
        });
    }

    cluster
}

/// Populates storage outside the measured execution interval.
fn populate(mut execute: impl FnMut(&[Operation])) {
    for start in (0..ENTRIES).step_by(1024) {
        let end = (start + 1024).min(ENTRIES);

        let operations: Vec<_> = (start..end)
            .map(|index| Operation::Put {
                key: key(index),
                value: vec![42; VALUE_SIZE],
            })
            .collect();

        execute(&operations);
    }
}

/// Measures aggregate throughput across independent clients.
///
/// Each client receives a disjoint portion of the workload.
/// Connections are warmed before the timed interval begins.
fn concurrent<C, Connect, Execute>(
    operations: &[Operation],
    clients: usize,
    batch_size: usize,
    connect: Connect,
    execute: Execute,
) -> Duration
where
    Connect: Fn() -> C + Sync,
    Execute: Fn(&mut C, &[Operation]) + Sync,
{
    let ready = Barrier::new(clients + 1);
    let start = Barrier::new(clients + 1);
    let chunk_size = operations.len().div_ceil(clients);

    thread::scope(|scope| {
        let mut handles = Vec::with_capacity(clients);

        for chunk in operations.chunks(chunk_size) {
            let connect = &connect;
            let execute = &execute;
            let ready = &ready;
            let start = &start;

            handles.push(scope.spawn(move || {
                let mut client = connect();

                execute(&mut client, &chunk[..batch_size.min(chunk.len())]);

                ready.wait();
                start.wait();

                for batch in chunk.chunks(batch_size) {
                    execute(&mut client, batch);
                }
            }));
        }

        ready.wait();

        let timer = Instant::now();

        start.wait();

        for handle in handles {
            handle.join().unwrap();
        }

        timer.elapsed()
    })
}

/// Reports aggregate operation cost and throughput.
fn report(name: &str, operations: usize, elapsed: Duration) {
    let seconds = elapsed.as_secs_f64();
    let nanos = seconds * 1_000_000_000.0 / operations as f64;
    let throughput = operations as f64 / seconds / 1_000_000.0;

    println!("{name:<42} {nanos:>10.2} ns/op {throughput:>8.2} Mops/s");
}
