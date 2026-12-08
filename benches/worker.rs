use std::hint::black_box;
use std::sync::Barrier;
use std::thread;
use std::time::Instant;

use ori::Operation;
use ori::engine::{RoutedOperation, Shard, Worker};

const ENTRIES: usize = 1_048_576;
const VALUE_SIZE: usize = 128;
const QUEUE_CAPACITY: usize = 64;

/// Creates a worker with an independently populated shard.
fn create_worker(id: u32, count: usize) -> Worker {
    let mut shard = Shard::with_capacity(id, count);

    for index in 0..count {
        let key = (index as u64).to_be_bytes().to_vec();
        let value = vec![42; VALUE_SIZE];

        shard.storage_mut().put(key, value);
    }

    Worker::spawn(vec![shard], QUEUE_CAPACITY)
}

/// Prepares read operations outside the measured execution path.
fn operations(count: usize) -> Vec<Operation> {
    (0..count)
        .map(|index| Operation::Get {
            key: (index as u64).to_be_bytes().to_vec(),
        })
        .collect()
}

/// Groups operations into batches targeting the same shard.
fn batches(shard: u32, count: usize, batch_size: usize) -> Vec<Vec<RoutedOperation>> {
    let mut operations = operations(count).into_iter();
    let mut batches = Vec::with_capacity(count.div_ceil(batch_size));

    loop {
        let batch: Vec<_> = operations
            .by_ref()
            .take(batch_size)
            .map(|operation| RoutedOperation { shard, operation })
            .collect();

        if batch.is_empty() {
            break;
        }

        batches.push(batch);
    }

    batches
}

/// Reports throughput and amortized execution time per operation.
fn report(name: &str, count: usize, elapsed: f64) {
    let ns_per_op = elapsed * 1_000_000_000.0 / count as f64;
    let ops_per_sec = count as f64 / elapsed;

    println!(
        "{name:<32} {ns_per_op:>10.2} ns/op {:>10.2} Mops/s",
        ops_per_sec / 1_000_000.0
    );
}

/// Measures the cost of submitting each operation independently.
fn single() {
    let worker = create_worker(0, ENTRIES);
    let operations = operations(ENTRIES);

    let start = Instant::now();

    for operation in operations {
        black_box(worker.execute(0, operation).unwrap());
    }

    report("single", ENTRIES, start.elapsed().as_secs_f64());
}

/// Measures how batching amortizes communication overhead.
fn batched(batch_size: usize) {
    let worker = create_worker(0, ENTRIES);
    let batches = batches(0, ENTRIES, batch_size);

    let start = Instant::now();

    for batch in batches {
        let responses = worker.execute_batch(batch).unwrap();

        for response in responses {
            black_box(response.unwrap());
        }
    }

    report(
        &format!("batch/{batch_size}"),
        ENTRIES,
        start.elapsed().as_secs_f64(),
    );
}

/// Measures aggregate throughput across independent workers.
///
/// The total working set remains constant as the number of
/// workers increases. A barrier synchronizes the producers
/// so their execution overlaps.
fn parallel(worker_count: usize, batch_size: usize) {
    let entries_per_worker = ENTRIES / worker_count;

    let workers: Vec<_> = (0..worker_count)
        .map(|index| create_worker(index as u32, entries_per_worker))
        .collect();

    let batches: Vec<_> = (0..worker_count)
        .map(|index| batches(index as u32, entries_per_worker, batch_size))
        .collect();

    let ready = Barrier::new(worker_count + 1);
    let start = Barrier::new(worker_count + 1);

    let elapsed = thread::scope(|scope| {
        let mut handles = Vec::with_capacity(worker_count);

        for (worker, batches) in workers.iter().zip(batches) {
            let ready = &ready;
            let start = &start;

            handles.push(scope.spawn(move || {
                ready.wait();
                start.wait();

                for batch in batches {
                    let responses = worker.execute_batch(batch).unwrap();

                    for response in responses {
                        black_box(response.unwrap());
                    }
                }
            }));
        }

        ready.wait();

        let timer = Instant::now();

        start.wait();

        for handle in handles {
            handle.join().unwrap();
        }

        timer.elapsed().as_secs_f64()
    });

    report(
        &format!("parallel/{worker_count}/batch/{batch_size}"),
        ENTRIES,
        elapsed,
    );
}

fn main() {
    println!("Ori worker benchmarks");
    println!("Entries: {ENTRIES}");
    println!("Key size: 8 bytes");
    println!("Value size: {VALUE_SIZE} bytes");
    println!("Queue capacity: {QUEUE_CAPACITY}");

    println!("\nIndividual execution");

    single();

    println!("\nBatch execution");

    for batch_size in [1, 16, 64, 256, 1024] {
        batched(batch_size);
    }

    println!("\nParallel execution");

    for worker_count in [1, 2, 4, 8] {
        parallel(worker_count, 256);
    }
}
