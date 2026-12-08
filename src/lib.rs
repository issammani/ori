//! A minimal distributed key-value store.

#![forbid(unsafe_code)]

pub mod frame;
mod hash;
mod operation;
pub mod protocol;
mod server;
mod shard;
mod storage;
mod worker;

pub use hash::hash;
pub use operation::{Operation, Response, RoutedOperation};
pub use server::{Server, ServerError};
pub use shard::{Shard, ShardId, shard_for};
pub use storage::Storage;
pub use worker::{Worker, WorkerError};
