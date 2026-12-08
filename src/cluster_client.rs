//! Client-side routing across a static cluster.

use std::collections::HashMap;
use std::collections::hash_map::Entry;

use crate::batch;
use crate::connection::Connection;
use crate::protocol::WireOperation;
use crate::{ClientBuilder, ClientError, ClusterConfig, NodeConfig, NodeId, Operation, Response};

/// Routes operations directly to shard owners.
///
/// Connections are established lazily and reused across
/// requests. No intermediate node participates in routing.
pub(crate) struct ClusterClient {
    cluster: ClusterConfig,
    connections: HashMap<NodeId, Connection>,
    settings: ClientBuilder,
}

impl ClusterClient {
    /// Creates a client using the supplied cluster configuration.
    ///
    /// No network connections are established until an
    /// operation is submitted.
    pub(crate) fn new(cluster: ClusterConfig, settings: ClientBuilder) -> Self {
        Self {
            cluster,
            connections: HashMap::new(),
            settings,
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

        connection(&mut self.connections, node, self.settings)?.execute_wire(operation)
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
        batch::execute(
            &self.cluster,
            &mut self.connections,
            operations,
            self.settings,
        )
    }
}

/// Returns an existing connection or establishes a new one.
pub(crate) fn connection(
    connections: &mut HashMap<NodeId, Connection>,
    node: NodeConfig,
    settings: ClientBuilder,
) -> Result<&mut Connection, ClientError> {
    match connections.entry(node.id) {
        Entry::Occupied(entry) => Ok(entry.into_mut()),
        Entry::Vacant(entry) => {
            let connection = Connection::connect(node.address, settings)?;

            Ok(entry.insert(connection))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::num::NonZeroU32;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    use crate::Batch;
    use crate::frame::read_frame;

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
        let client = ClusterClient::new(configuration(), ClientBuilder::new());

        assert!(client.connections.is_empty());
    }

    #[test]
    fn accepts_empty_batch() {
        let mut client = ClusterClient::new(configuration(), ClientBuilder::new());

        assert!(client.execute_batch(&[]).is_empty());
        assert!(client.connections.is_empty());
    }

    #[test]
    fn accepts_constructed_empty_batch() {
        let mut client = ClusterClient::new(configuration(), ClientBuilder::new());
        let batch = Batch::new();

        assert!(client.execute_batch(batch.operations()).is_empty());
        assert!(client.connections.is_empty());
    }

    #[test]
    fn applies_timeouts_to_lazy_batch_connections() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();

        let cluster = ClusterConfig::balanced(
            NonZeroU32::MIN,
            vec![NodeConfig {
                id: 0,
                address: listener.local_addr().unwrap(),
            }],
        )
        .unwrap();

        let (release, wait) = mpsc::channel();

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut input = Vec::new();

            assert!(read_frame(&mut stream, &mut input).unwrap());

            wait.recv_timeout(Duration::from_secs(5)).unwrap();
        });

        let mut client = ClientBuilder::new()
            .read_timeout(Duration::from_millis(100))
            .cluster(cluster);

        let responses = client.execute_batch(Batch::new().get("key"));

        release.send(()).unwrap();
        server.join().unwrap();

        assert_eq!(responses.len(), 1);
        assert!(responses[0].as_ref().unwrap_err().is_timeout());
    }
}
