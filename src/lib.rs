//! A minimal distributed key-value store.

#![forbid(unsafe_code)]

mod hash;
mod shard;
mod storage;

pub use hash::hash;
pub use shard::{Shard, ShardId, shard_for};
pub use storage::Storage;
