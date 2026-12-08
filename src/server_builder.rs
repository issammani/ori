//! Configuration and construction of ori servers.

use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::num::NonZeroU32;
use std::thread;

use crate::{ClusterConfig, NodeId, Server};

const DEFAULT_ADDRESS: &str = "127.0.0.1:7400";
const DEFAULT_SHARDS: u32 = 256;
const DEFAULT_QUEUE_CAPACITY: usize = 64;

/// The deployment configuration of a server.
enum Deployment {
    Standalone {
        address: io::Result<Vec<SocketAddr>>,
        shards: u32,
    },
    Cluster {
        config: ClusterConfig,
        id: NodeId,
    },
}

/// Configures a standalone or cluster server.
pub struct ServerBuilder {
    deployment: Deployment,
    workers: u32,
    queue_capacity: usize,
}

impl Default for ServerBuilder {
    fn default() -> Self {
        let workers = thread::available_parallelism()
            .ok()
            .and_then(|count| u32::try_from(count.get()).ok())
            .unwrap_or(1);

        Self {
            deployment: Deployment::Standalone {
                address: resolve(DEFAULT_ADDRESS),
                shards: DEFAULT_SHARDS,
            },
            workers,
            queue_capacity: DEFAULT_QUEUE_CAPACITY,
        }
    }
}

impl ServerBuilder {
    /// Creates a builder with the default server configuration.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the listening address of a standalone server.
    ///
    /// Switching from a cluster configuration restores the
    /// default standalone shard count.
    pub fn address(mut self, address: impl ToSocketAddrs) -> Self {
        let shards = match self.deployment {
            Deployment::Standalone { shards, .. } => shards,
            Deployment::Cluster { .. } => DEFAULT_SHARDS,
        };

        self.deployment = Deployment::Standalone {
            address: resolve(address),
            shards,
        };

        self
    }

    /// Sets the shard count of a standalone server.
    ///
    /// Cluster servers derive their shard count from the
    /// cluster configuration.
    pub fn shards(mut self, count: u32) -> Self {
        if let Deployment::Standalone { shards, .. } = &mut self.deployment {
            *shards = count;
        }

        self
    }

    /// Sets the maximum number of local storage workers.
    pub fn workers(mut self, count: u32) -> Self {
        self.workers = count;

        self
    }

    /// Sets the request queue capacity of each worker.
    ///
    /// A capacity of zero uses a synchronous handoff between
    /// the submitting thread and the worker.
    pub fn queue_capacity(mut self, capacity: usize) -> Self {
        self.queue_capacity = capacity;

        self
    }

    /// Configures the server as a member of a static cluster.
    ///
    /// The cluster determines the listening address and
    /// shard ownership of the selected node.
    pub fn cluster(mut self, config: &ClusterConfig, id: NodeId) -> Self {
        self.deployment = Deployment::Cluster {
            config: config.clone(),
            id,
        };

        self
    }

    /// Validates the configuration, binds the server and
    /// starts its storage workers.
    pub fn build(self) -> io::Result<Server> {
        let workers = nonzero(self.workers, "worker count")?;

        match self.deployment {
            Deployment::Standalone { address, shards } => {
                let shards = nonzero(shards, "shard count")?;
                let addresses = address?;

                Server::bind_standalone(addresses.as_slice(), shards, workers, self.queue_capacity)
            }
            Deployment::Cluster { config, id } => {
                Server::bind_cluster(&config, id, workers, self.queue_capacity)
            }
        }
    }
}

/// Resolves an address while preserving resolution failures
/// until the builder is consumed.
fn resolve(address: impl ToSocketAddrs) -> io::Result<Vec<SocketAddr>> {
    address.to_socket_addrs().map(Iterator::collect)
}

/// Validates a configuration count.
fn nonzero(value: u32, name: &str) -> io::Result<NonZeroU32> {
    NonZeroU32::new(value).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{name} must be greater than zero"),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::NodeConfig;

    #[test]
    fn builds_standalone_server() {
        let server = ServerBuilder::new()
            .address("127.0.0.1:0")
            .shards(16)
            .workers(2)
            .queue_capacity(8)
            .build()
            .unwrap();

        assert_ne!(server.local_addr().unwrap().port(), 0);
    }

    #[test]
    fn rejects_zero_shards() {
        let result = ServerBuilder::new()
            .address("127.0.0.1:0")
            .shards(0)
            .build();

        assert!(matches!(
            result,
            Err(error) if error.kind() == io::ErrorKind::InvalidInput
        ));
    }

    #[test]
    fn rejects_zero_workers() {
        let result = ServerBuilder::new()
            .address("127.0.0.1:0")
            .workers(0)
            .build();

        assert!(matches!(
            result,
            Err(error) if error.kind() == io::ErrorKind::InvalidInput
        ));
    }

    #[test]
    fn accepts_zero_queue_capacity() {
        let result = ServerBuilder::new()
            .address("127.0.0.1:0")
            .workers(1)
            .queue_capacity(0)
            .build();

        assert!(result.is_ok());
    }

    #[test]
    fn rejects_invalid_address() {
        let result = ServerBuilder::new().address("invalid-address").build();

        assert!(result.is_err());
    }

    #[test]
    fn builds_cluster_server() {
        let cluster = ClusterConfig::balanced(
            NonZeroU32::new(16).unwrap(),
            vec![NodeConfig {
                id: 0,
                address: "127.0.0.1:0".parse().unwrap(),
            }],
        )
        .unwrap();

        let server = ServerBuilder::new()
            .cluster(&cluster, 0)
            .workers(2)
            .build()
            .unwrap();

        assert_ne!(server.local_addr().unwrap().port(), 0);
    }

    #[test]
    fn rejects_unknown_cluster_node() {
        let cluster = ClusterConfig::balanced(
            NonZeroU32::MIN,
            vec![NodeConfig {
                id: 0,
                address: "127.0.0.1:0".parse().unwrap(),
            }],
        )
        .unwrap();

        let result = ServerBuilder::new().cluster(&cluster, 42).build();

        assert!(matches!(
            result,
            Err(error) if error.kind() == io::ErrorKind::InvalidInput
        ));
    }
}
