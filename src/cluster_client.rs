//! Client-side routing across a static cluster.

use std::collections::HashMap;
use std::collections::hash_map::Entry;

use crate::batch;
use crate::protocol::WireOperation;
use crate::{Client, ClientError, ClusterConfig, NodeConfig, NodeId, Operation, Response};

/// A client that routes operations directly to shard owners.
///
/// Connections are established lazily and reused across
/// requests. No intermediate node participates in routing.
pub struct ClusterClient {
    cluster: ClusterConfig,
    connections: HashMap<NodeId, Client>,
}

impl ClusterClient {
    /// Creates a client using the supplied cluster configuration.
    ///
    /// No network connections are established until an
    /// operation is submitted.
    pub fn new(cluster: ClusterConfig) -> Self {
        Self {
            cluster,
            connections: HashMap::new(),
        }
    }

    /// Returns the cluster configuration used for routing.
    pub fn cluster(&self) -> &ClusterConfig {
        &self.cluster
    }

    /// Returns the value associated with a key.
    pub fn get(&mut self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>, ClientError> {
        let key = key.as_ref();

        self.client_for(key)?.get(key)
    }

    /// Inserts or replaces the value associated with a key.
    pub fn put(
        &mut self,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
    ) -> Result<(), ClientError> {
        let key = key.as_ref();

        self.client_for(key)?.put(key, value)
    }

    /// Removes a key, returning whether it existed.
    pub fn delete(&mut self, key: impl AsRef<[u8]>) -> Result<bool, ClientError> {
        let key = key.as_ref();

        self.client_for(key)?.delete(key)
    }

    /// Executes an operation directly against its owning node.
    pub fn execute(&mut self, operation: &Operation) -> Result<Response, ClientError> {
        let wire = WireOperation::from(operation);

        self.client_for(wire.key())?.execute(operation)
    }

    /// Executes operations concurrently across destination nodes.
    ///
    /// Operations targeting the same key retain their submission
    /// order. Responses preserve the order of the original batch.
    ///
    /// A distributed batch is not atomic. A failure on one node
    /// does not roll back operations executed on another node.
    pub fn execute_batch(
        &mut self,
        operations: impl AsRef<[Operation]>,
    ) -> Vec<Result<Response, ClientError>> {
        batch::execute(&self.cluster, &mut self.connections, operations.as_ref())
    }

    /// Resolves a key to its destination connection.
    fn client_for(&mut self, key: &[u8]) -> Result<&mut Client, ClientError> {
        let node = *self.cluster.route(key);

        connection(&mut self.connections, node)
    }
}

/// Returns an existing connection or establishes a new one.
pub(crate) fn connection(
    connections: &mut HashMap<NodeId, Client>,
    node: NodeConfig,
) -> Result<&mut Client, ClientError> {
    match connections.entry(node.id) {
        Entry::Occupied(entry) => Ok(entry.into_mut()),
        Entry::Vacant(entry) => {
            let client = Client::connect(node.address)?;

            Ok(entry.insert(client))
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

        assert!(client.execute_batch([]).is_empty());
        assert!(client.connections.is_empty());
    }

    #[test]
    fn accepts_constructed_empty_batch() {
        let mut client = ClusterClient::new(configuration());
        let batch = Batch::new();

        assert!(client.execute_batch(&batch).is_empty());
        assert!(client.connections.is_empty());
    }
}
