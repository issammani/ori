//! A minimal distributed key-value store.

#![forbid(unsafe_code)]

mod hash;
mod storage;

pub use hash::hash;
pub use storage::Storage;
