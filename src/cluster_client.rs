//! Client-side routing across a static cluster.

use std::collections::HashMap;
use std::collections::hash_map::Entry;

use crate::batch;
use crate::connection::Connection;
use crate::protocol::WireOperation;
use crate::{ClientError, ClusterConfig, NodeConfig, NodeId, Operation, Response};

/// Routes operations directly to shard owners.
///
/// Connections are established lazily and reused across
/// requests. No intermediate node participates in routing.
pub(crate) struct ClusterClient {
    cluster: ClusterConfig,
    connections: HashMap<NodeId, Connection>,
}

impl ClusterClient {
    /// Creates a client using the supplied cluster configuration.
    ///
    /// No network connections are established until an
    /// operation is submitted.
    pub(crate) fn new(cluster: ClusterConfig) -> Self {
        Self {
            cluster,
            connections: HashMap::new(),
        }
    }

    /// Returns the cluster configuration used for routing.
    pub(crate) fn cluster(&self) -> &ClusterConfig {
        &self.cluster
    }

    /// Executes a borrowed operation directly against its owning node.
    pub(crate) fn execute_wire(
        &mut self,
        operation: WireOperation<'_>,
    ) -> Result<Response, ClientError> {
        let node = *self.cluster.route(operation.key());

        connection(&mut self.connections, node)?.execute_wire(operation)
    }

    /// Executes operations concurrently across destination nodes.
    ///
    /// Operations targeting the same key retain their submission
    /// order. Responses preserve the order of the original batch.
    ///
    /// A distributed batch is not atomic. A failure on one node
    /// does not roll back operations executed on another node.
    pub(crate) fn execute_batch(
        &mut self,
        operations: &[Operation],
    ) -> Vec<Result<Response, ClientError>> {
        batch::execute(&self.cluster, &mut self.connections, operations)
    }
}

/// Returns an existing connection or establishes a new one.
pub(crate) fn connection(
    connections: &mut HashMap<NodeId, Connection>,
    node: NodeConfig,
) -> Result<&mut Connection, ClientError> {
    match connections.entry(node.id) {
        Entry::Occupied(entry) => Ok(entry.into_mut()),
        Entry::Vacant(entry) => {
            let connection = Connection::connect(node.address)?;

            Ok(entry.insert(connection))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroU32;

    use crate::Batch;

    fn configuration() -> ClusterConfig {
        ClusterConfig::balanced(
            NonZeroU32::MIN,
            vec![NodeConfig {
                id: 0,
                address: "127.0.0.1:7400".parse().unwrap(),
            }],
        )
        .unwrap()
    }

    #[test]
    fn establishes_connections_lazily() {
        let client = ClusterClient::new(configuration());

        assert!(client.connections.is_empty());
    }

    #[test]
    fn accepts_empty_batch() {
        let mut client = ClusterClient::new(configuration());

        assert!(client.execute_batch(&[]).is_empty());
        assert!(client.connections.is_empty());
    }

    #[test]
    fn accepts_constructed_empty_batch() {
        let mut client = ClusterClient::new(configuration());
        let batch = Batch::new();

        assert!(client.execute_batch(batch.operations()).is_empty());
        assert!(client.connections.is_empty());
    }
}
