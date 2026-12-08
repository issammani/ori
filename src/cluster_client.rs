//! Client-side routing across a static cluster.

use std::collections::HashMap;
use std::collections::hash_map::Entry;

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
    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, ClientError> {
        self.client_for(key)?.get(key)
    }

    /// Inserts or replaces the value associated with a key.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), ClientError> {
        self.client_for(key)?.put(key, value)
    }

    /// Removes a key, returning whether it existed.
    pub fn delete(&mut self, key: &[u8]) -> Result<bool, ClientError> {
        self.client_for(key)?.delete(key)
    }

    /// Executes an operation directly against its owning node.
    pub fn execute(&mut self, operation: &Operation) -> Result<Response, ClientError> {
        let key = match operation {
            Operation::Get { key } | Operation::Put { key, .. } | Operation::Delete { key } => key,
        };

        self.client_for(key)?.execute(operation)
    }

    /// Resolves a key to its destination connection.
    fn client_for(&mut self, key: &[u8]) -> Result<&mut Client, ClientError> {
        let node = *self.cluster.route(key);

        self.connection(node)
    }

    /// Returns an existing connection or establishes a new one.
    fn connection(&mut self, node: NodeConfig) -> Result<&mut Client, ClientError> {
        match self.connections.entry(node.id) {
            Entry::Occupied(entry) => Ok(entry.into_mut()),
            Entry::Vacant(entry) => {
                let client = Client::connect(node.address)?;

                Ok(entry.insert(client))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::num::NonZeroU32;
    use std::thread;

    use kata::{Encode, decode};

    use crate::frame::{read_frame, write_frame};
    use crate::protocol::{Reply, Request, WireOperation, WireResponse};

    #[test]
    fn establishes_connections_lazily() {
        let cluster = ClusterConfig::balanced(
            NonZeroU32::MIN,
            vec![NodeConfig {
                id: 0,
                address: "127.0.0.1:7400".parse().unwrap(),
            }],
        )
        .unwrap();

        let client = ClusterClient::new(cluster);

        assert!(client.connections.is_empty());
    }

    #[test]
    fn routes_requests_directly_to_owning_nodes() {
        let first = TcpListener::bind("127.0.0.1:0").unwrap();
        let second = TcpListener::bind("127.0.0.1:0").unwrap();

        let cluster = ClusterConfig::balanced(
            NonZeroU32::new(16).unwrap(),
            vec![
                NodeConfig {
                    id: 0,
                    address: first.local_addr().unwrap(),
                },
                NodeConfig {
                    id: 1,
                    address: second.local_addr().unwrap(),
                },
            ],
        )
        .unwrap();

        let first = thread::spawn(move || {
            serve_gets(first, b"foobar", b"first", 2);
        });

        let second = thread::spawn(move || {
            serve_gets(second, b"hello", b"second", 1);
        });

        let mut client = ClusterClient::new(cluster);

        assert_eq!(client.get(b"foobar").unwrap(), Some(b"first".to_vec()));

        assert_eq!(client.get(b"hello").unwrap(), Some(b"second".to_vec()));

        assert_eq!(client.get(b"foobar").unwrap(), Some(b"first".to_vec()));

        assert_eq!(client.connections.len(), 2);

        first.join().unwrap();
        second.join().unwrap();
    }

    fn serve_gets(listener: TcpListener, key: &[u8], value: &[u8], count: usize) {
        let (mut stream, _) = listener.accept().unwrap();

        let mut input = Vec::new();
        let mut output = [0; 128];

        for _ in 0..count {
            assert!(read_frame(&mut stream, &mut input).unwrap());

            let request: Request<'_> = decode(&input).unwrap();

            assert_eq!(request, Request::Single(WireOperation::Get { key }));

            let reply = Reply::Single(WireResponse::Value { value });

            let length = reply.encode_into(&mut output).unwrap();

            write_frame(&mut stream, &output[..length]).unwrap();
        }
    }
}
