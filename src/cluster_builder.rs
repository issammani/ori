//! Construction of static cluster configurations.

use std::net::SocketAddr;
use std::num::NonZeroU32;

use crate::{ClusterConfig, ClusterError, NodeConfig, NodeId};

const DEFAULT_SHARDS: u32 = 256;

/// Configures cluster membership and shard ownership.
///
/// Shards are distributed in round-robin order unless explicit
/// ownership is supplied.
pub struct ClusterBuilder {
    shards: u32,
    nodes: Vec<NodeConfig>,
    owners: Option<Vec<NodeId>>,
    error: Option<ClusterError>,
}

impl Default for ClusterBuilder {
    fn default() -> Self {
        Self {
            shards: DEFAULT_SHARDS,
            nodes: Vec::new(),
            owners: None,
            error: None,
        }
    }
}

impl ClusterBuilder {
    /// Creates an empty cluster builder with the default shard count.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the total number of shards in the cluster.
    pub fn shards(mut self, count: u32) -> Self {
        self.shards = count;

        self
    }

    /// Adds a node using its identity and network address.
    ///
    /// Invalid addresses are reported when the configuration
    /// is built.
    pub fn node(mut self, id: NodeId, address: impl AsRef<str>) -> Self {
        match address.as_ref().parse::<SocketAddr>() {
            Ok(address) => {
                self.nodes.push(NodeConfig { id, address });
            }
            Err(_) => {
                if self.error.is_none() {
                    self.error = Some(ClusterError::InvalidAddress(id));
                }
            }
        }

        self
    }

    /// Adds a node with an existing socket address.
    pub fn node_addr(mut self, id: NodeId, address: SocketAddr) -> Self {
        self.nodes.push(NodeConfig { id, address });

        self
    }

    /// Sets explicit shard ownership.
    ///
    /// Each entry identifies the node owning the shard at
    /// the corresponding position.
    pub fn owners(mut self, owners: impl Into<Vec<NodeId>>) -> Self {
        self.owners = Some(owners.into());

        self
    }

    /// Validates and constructs the cluster configuration.
    pub fn build(self) -> Result<ClusterConfig, ClusterError> {
        if let Some(error) = self.error {
            return Err(error);
        }

        let shards = NonZeroU32::new(self.shards).ok_or(ClusterError::InvalidShardCount)?;

        match self.owners {
            Some(owners) => ClusterConfig::new(shards, self.nodes, owners),
            None => ClusterConfig::balanced(shards, self.nodes),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_balanced_cluster() {
        let cluster = ClusterBuilder::new()
            .shards(4)
            .node(0, "127.0.0.1:7400")
            .node(1, "127.0.0.1:7401")
            .build()
            .unwrap();

        assert_eq!(cluster.node_count(), 2);
        assert_eq!(cluster.shard_count().get(), 4);
        assert_eq!(cluster.shards_for(0).collect::<Vec<_>>(), vec![0, 2]);
        assert_eq!(cluster.shards_for(1).collect::<Vec<_>>(), vec![1, 3]);
    }

    #[test]
    fn uses_default_shard_count() {
        let cluster = ClusterBuilder::new()
            .node(0, "127.0.0.1:7400")
            .build()
            .unwrap();

        assert_eq!(cluster.shard_count().get(), DEFAULT_SHARDS);
    }

    #[test]
    fn supports_explicit_ownership() {
        let cluster = ClusterBuilder::new()
            .shards(4)
            .node(0, "127.0.0.1:7400")
            .node(1, "127.0.0.1:7401")
            .owners([1, 1, 0, 0])
            .build()
            .unwrap();

        assert_eq!(cluster.shards_for(0).collect::<Vec<_>>(), vec![2, 3]);
        assert_eq!(cluster.shards_for(1).collect::<Vec<_>>(), vec![0, 1]);
    }

    #[test]
    fn accepts_socket_addresses() {
        let address: SocketAddr = "127.0.0.1:7400".parse().unwrap();

        let cluster = ClusterBuilder::new().node_addr(0, address).build().unwrap();

        assert_eq!(cluster.node(0).unwrap().address, address);
    }

    #[test]
    fn rejects_zero_shards() {
        let result = ClusterBuilder::new()
            .shards(0)
            .node(0, "127.0.0.1:7400")
            .build();

        assert!(matches!(result, Err(ClusterError::InvalidShardCount)));
    }

    #[test]
    fn rejects_invalid_addresses() {
        let result = ClusterBuilder::new().node(42, "invalid-address").build();

        assert!(matches!(result, Err(ClusterError::InvalidAddress(42))));
    }

    #[test]
    fn rejects_duplicate_nodes() {
        let result = ClusterBuilder::new()
            .node(0, "127.0.0.1:7400")
            .node(0, "127.0.0.1:7401")
            .build();

        assert!(matches!(result, Err(ClusterError::DuplicateNode(0))));
    }
}
