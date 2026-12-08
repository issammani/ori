//! A minimal distributed key-value store.

#![forbid(unsafe_code)]

mod storage;

pub use storage::Storage;
