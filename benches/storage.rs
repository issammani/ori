use std::hint::black_box;
use std::time::Instant;

use ori::Storage;

const ENTRIES: usize = 1_000_000;
const VALUE_SIZE: usize = 128;

/// Generates distinct binary keys of fixed length.
fn keys(start: usize, count: usize) -> Vec<Vec<u8>> {
    (start..start + count)
        .map(|index| (index as u64).to_be_bytes().to_vec())
        .collect()
}

/// Prepares owned entries outside the measured operation.
fn entries(count: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
    keys(0, count)
        .into_iter()
        .map(|key| (key, vec![42; VALUE_SIZE]))
        .collect()
}

/// Creates a populated store with preallocated capacity.
fn populated_storage() -> Storage {
    let mut storage = Storage::with_capacity(ENTRIES);

    for (key, value) in entries(ENTRIES) {
        storage.put(key, value);
    }

    storage
}

/// Measures the average execution time and throughput
/// of a fixed number of operations.
fn benchmark(name: &str, count: usize, operation: impl FnOnce()) {
    let start = Instant::now();

    operation();

    let elapsed = start.elapsed().as_secs_f64();
    let ns_per_op = elapsed * 1_000_000_000.0 / count as f64;
    let ops_per_sec = count as f64 / elapsed;

    println!(
        "{name:<24} {ns_per_op:>10.2} ns/op {:>10.2} Mops/s",
        ops_per_sec / 1_000_000.0
    );
}

fn get_existing() {
    let storage = populated_storage();
    let keys = keys(0, ENTRIES);

    benchmark("get/existing", ENTRIES, || {
        for key in &keys {
            black_box(storage.get(black_box(key)));
        }
    });
}

fn get_missing() {
    let storage = populated_storage();
    let keys = keys(ENTRIES, ENTRIES);

    benchmark("get/missing", ENTRIES, || {
        for key in &keys {
            black_box(storage.get(black_box(key)));
        }
    });
}

fn insert() {
    let mut storage = Storage::with_capacity(ENTRIES);
    let entries = entries(ENTRIES);

    benchmark("put/insert", ENTRIES, || {
        for (key, value) in entries {
            black_box(storage.put(black_box(key), black_box(value)));
        }
    });

    assert_eq!(storage.len(), ENTRIES);
}

fn update() {
    let mut storage = populated_storage();
    let entries = entries(ENTRIES);

    benchmark("put/update", ENTRIES, || {
        for (key, value) in entries {
            black_box(storage.put(black_box(key), black_box(value)));
        }
    });

    assert_eq!(storage.len(), ENTRIES);
}

fn delete() {
    let mut storage = populated_storage();
    let keys = keys(0, ENTRIES);

    benchmark("delete/existing", ENTRIES, || {
        for key in &keys {
            black_box(storage.delete(black_box(key)));
        }
    });

    assert!(storage.is_empty());
}

fn main() {
    println!("Ori storage benchmarks");
    println!("Entries: {ENTRIES}");
    println!("Key size: 8 bytes");
    println!("Value size: {VALUE_SIZE} bytes");
    println!();

    get_existing();
    get_missing();
    insert();
    update();
    delete();
}
