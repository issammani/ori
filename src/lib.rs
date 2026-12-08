//! A minimal distributed key-value store.

#![forbid(unsafe_code)]

mod batch;
mod batch_builder;
mod client;
mod client_builder;
mod cluster;
mod cluster_builder;
mod cluster_client;
mod codec;
mod connection;
pub mod engine;
mod error;
pub mod frame;
mod hash;
mod node;
mod operation;
pub mod protocol;
mod server;
mod server_builder;
mod shard;
mod storage;
mod typed;
mod worker;

pub use batch_builder::Batch;
pub use client::{Client, ClientError};
pub use client_builder::ClientBuilder;
pub use cluster::{ClusterConfig, ClusterError, NodeConfig, NodeId};
pub use cluster_builder::ClusterBuilder;
pub use operation::{Operation, Response};
pub use server::{Server, ServerError};
pub use server_builder::ServerBuilder;
pub use storage::Storage;

pub(crate) use engine::{RoutedOperation, Shard, ShardId, Worker, WorkerError, hash, shard_for};
