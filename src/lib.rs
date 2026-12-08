//! A minimal distributed key-value store.

#![forbid(unsafe_code)]

mod hash;
mod operation;
mod shard;
mod storage;
mod worker;

pub use hash::hash;
pub use operation::{Operation, Response, RoutedOperation};
pub use shard::{Shard, ShardId, shard_for};
pub use storage::Storage;
pub use worker::{Worker, WorkerError};
