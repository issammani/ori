//! Static cluster membership and shard ownership.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::num::NonZeroU32;

use crate::{ClusterBuilder, ShardId, shard_for};

/// Identifies a node within a cluster.
pub type NodeId = u32;

/// The identity and network address of a cluster node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeConfig {
    pub id: NodeId,
    pub address: SocketAddr,
}

/// An invalid cluster configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterError {
    EmptyCluster,
    DuplicateNode(NodeId),
    DuplicateAddress(SocketAddr),
    InvalidAssignmentCount,
    UnknownNode(NodeId),
    InvalidShardCount,
    InvalidAddress(NodeId),
}

/// Static membership and ownership information for a cluster.
///
/// Shard ownership is stored in a dense table indexed by
/// shard identity, allowing direct routing without searching
/// the cluster membership.
#[derive(Debug, Clone)]
pub struct ClusterConfig {
    shard_count: NonZeroU32,
    nodes: HashMap<NodeId, NodeConfig>,
    owners: Vec<NodeId>,
}

impl ClusterConfig {
    /// Creates a builder for configuring cluster membership
    /// and shard ownership.
    pub fn builder() -> ClusterBuilder {
        ClusterBuilder::new()
    }

    /// Creates a cluster with explicit shard ownership.
    ///
    /// The position of each entry in `owners` identifies
    /// the shard assigned to that node.
    pub fn new(
        shard_count: NonZeroU32,
        nodes: Vec<NodeConfig>,
        owners: Vec<NodeId>,
    ) -> Result<Self, ClusterError> {
        if nodes.is_empty() {
            return Err(ClusterError::EmptyCluster);
        }

        if owners.len() != shard_count.get() as usize {
            return Err(ClusterError::InvalidAssignmentCount);
        }

        let mut membership = HashMap::with_capacity(nodes.len());
        let mut addresses = HashSet::with_capacity(nodes.len());

        for node in nodes {
            if membership.contains_key(&node.id) {
                return Err(ClusterError::DuplicateNode(node.id));
            }

            if !addresses.insert(node.address) {
                return Err(ClusterError::DuplicateAddress(node.address));
            }

            membership.insert(node.id, node);
        }

        for &owner in &owners {
            if !membership.contains_key(&owner) {
                return Err(ClusterError::UnknownNode(owner));
            }
        }

        Ok(Self {
            shard_count,
            nodes: membership,
            owners,
        })
    }

    /// Creates a cluster by assigning shards to nodes
    /// in round-robin order.
    ///
    /// Nodes are ordered by identity so the resulting ownership
    /// mapping does not depend on the input order.
    pub fn balanced(
        shard_count: NonZeroU32,
        mut nodes: Vec<NodeConfig>,
    ) -> Result<Self, ClusterError> {
        if nodes.is_empty() {
            return Err(ClusterError::EmptyCluster);
        }

        nodes.sort_unstable_by_key(|node| node.id);

        let owners = (0..shard_count.get() as usize)
            .map(|index| nodes[index % nodes.len()].id)
            .collect();

        Self::new(shard_count, nodes, owners)
    }

    /// Returns the total number of shards in the cluster.
    pub fn shard_count(&self) -> NonZeroU32 {
        self.shard_count
    }

    /// Returns the number of configured nodes.
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    /// Returns the configuration of a particular node.
    pub fn node(&self, id: NodeId) -> Option<&NodeConfig> {
        self.nodes.get(&id)
    }

    /// Returns an iterator over the configured nodes.
    pub fn nodes(&self) -> impl Iterator<Item = &NodeConfig> {
        self.nodes.values()
    }

    /// Returns the identity of the node owning a shard.
    pub fn owner(&self, shard: ShardId) -> Option<NodeId> {
        self.owners.get(shard as usize).copied()
    }

    /// Returns the node responsible for a key.
    pub fn route(&self, key: &[u8]) -> &NodeConfig {
        let shard = shard_for(key, self.shard_count);
        let owner = self.owners[shard as usize];

        // Construction guarantees that every shard has a
        // corresponding node in the membership table.
        &self.nodes[&owner]
    }

    /// Returns the shards assigned to a node.
    pub fn shards_for(&self, node: NodeId) -> impl Iterator<Item = ShardId> + '_ {
        self.owners
            .iter()
            .enumerate()
            .filter_map(move |(shard, &owner)| (owner == node).then_some(shard as ShardId))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nodes() -> Vec<NodeConfig> {
        vec![
            NodeConfig {
                id: 0,
                address: "127.0.0.1:7400".parse().unwrap(),
            },
            NodeConfig {
                id: 1,
                address: "127.0.0.1:7401".parse().unwrap(),
            },
            NodeConfig {
                id: 2,
                address: "127.0.0.1:7402".parse().unwrap(),
            },
        ]
    }

    #[test]
    fn assigns_shards_across_nodes() {
        let cluster = ClusterConfig::balanced(NonZeroU32::new(12).unwrap(), nodes()).unwrap();

        assert_eq!(cluster.node_count(), 3);
        assert_eq!(cluster.shard_count().get(), 12);

        assert_eq!(cluster.shards_for(0).collect::<Vec<_>>(), vec![0, 3, 6, 9]);

        assert_eq!(cluster.shards_for(1).collect::<Vec<_>>(), vec![1, 4, 7, 10]);

        assert_eq!(cluster.shards_for(2).collect::<Vec<_>>(), vec![2, 5, 8, 11]);
    }

    #[test]
    fn supports_explicit_shard_assignments() {
        let cluster =
            ClusterConfig::new(NonZeroU32::new(4).unwrap(), nodes(), vec![2, 0, 2, 1]).unwrap();

        assert_eq!(cluster.owner(0), Some(2));
        assert_eq!(cluster.owner(1), Some(0));
        assert_eq!(cluster.owner(2), Some(2));
        assert_eq!(cluster.owner(3), Some(1));
        assert_eq!(cluster.owner(4), None);
    }

    #[test]
    fn routes_keys_to_shard_owners() {
        let cluster = ClusterConfig::balanced(NonZeroU32::new(16).unwrap(), nodes()).unwrap();

        assert_eq!(cluster.route(b"hello").id, 2);
        assert_eq!(cluster.route(b"foobar").id, 2);
    }

    #[test]
    fn assignment_is_independent_of_node_order() {
        let count = NonZeroU32::new(16).unwrap();

        let first = ClusterConfig::balanced(count, nodes()).unwrap();

        let mut reversed = nodes();
        reversed.reverse();

        let second = ClusterConfig::balanced(count, reversed).unwrap();

        assert_eq!(first.owners, second.owners);
    }

    #[test]
    fn rejects_empty_cluster() {
        let result = ClusterConfig::balanced(NonZeroU32::MIN, Vec::new());

        assert!(matches!(result, Err(ClusterError::EmptyCluster)));
    }

    #[test]
    fn rejects_duplicate_node_identities() {
        let mut nodes = nodes();
        nodes[1].id = nodes[0].id;

        let result = ClusterConfig::balanced(NonZeroU32::new(16).unwrap(), nodes);

        assert!(matches!(result, Err(ClusterError::DuplicateNode(0))));
    }

    #[test]
    fn rejects_duplicate_addresses() {
        let mut nodes = nodes();
        nodes[1].address = nodes[0].address;

        let result = ClusterConfig::balanced(NonZeroU32::new(16).unwrap(), nodes);

        assert!(matches!(result, Err(ClusterError::DuplicateAddress(_))));
    }

    #[test]
    fn rejects_incomplete_shard_assignments() {
        let result = ClusterConfig::new(NonZeroU32::new(4).unwrap(), nodes(), vec![0, 1, 2]);

        assert!(matches!(result, Err(ClusterError::InvalidAssignmentCount)));
    }

    #[test]
    fn rejects_unknown_shard_owners() {
        let result = ClusterConfig::new(NonZeroU32::new(4).unwrap(), nodes(), vec![0, 1, 2, 42]);

        assert!(matches!(result, Err(ClusterError::UnknownNode(42))));
    }
}
