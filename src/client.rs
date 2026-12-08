//! Client API for standalone and distributed deployments.

use std::io;
use std::net::ToSocketAddrs;
use std::sync::Arc;

use crate::cluster_client::ClusterClient;
use crate::connection::Connection;
use crate::frame::FrameError;
use crate::protocol::{WireError, WireOperation};
use crate::{ClientBuilder, ClusterConfig, Operation, Response};

/// An error encountered while communicating with a node.
#[derive(Debug)]
pub enum ClientError {
    Io(io::Error),
    Frame(FrameError),
    Codec(kata::Error),
    Remote(WireError),
    UnexpectedResponse,
    Disconnected,

    /// An operation that was not submitted following an earlier failure.
    NotExecuted,

    /// A failure shared by operations in the same batch.
    Batch(Arc<ClientError>),
}

impl ClientError {
    /// Returns whether the underlying failure was a socket timeout.
    ///
    /// Socket timeouts may be reported as either `TimedOut` or
    /// `WouldBlock`, depending on the operating system.
    pub fn is_timeout(&self) -> bool {
        match self {
            Self::Io(error) | Self::Frame(FrameError::Io(error)) => {
                matches!(
                    error.kind(),
                    io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                )
            }
            Self::Batch(error) => error.is_timeout(),
            _ => false,
        }
    }
}

impl From<io::Error> for ClientError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<FrameError> for ClientError {
    fn from(error: FrameError) -> Self {
        Self::Frame(error)
    }
}

impl From<kata::Error> for ClientError {
    fn from(error: kata::Error) -> Self {
        Self::Codec(error)
    }
}

impl From<WireError> for ClientError {
    fn from(error: WireError) -> Self {
        Self::Remote(error)
    }
}

/// The underlying deployment used by a client.
enum Backend {
    Standalone(Connection),
    Cluster(ClusterClient),
}

/// A client for a standalone ori server or a static cluster.
///
/// Connections and encoding buffers are reused across requests.
/// Cluster clients establish connections lazily and route
/// operations directly to the owning nodes.
pub struct Client {
    backend: Backend,
}

impl Client {
    /// Creates a builder for configuring client connections.
    pub fn builder() -> ClientBuilder {
        ClientBuilder::new()
    }

    /// Establishes a connection to a standalone server.
    pub fn connect(address: impl ToSocketAddrs) -> Result<Self, ClientError> {
        Self::builder().connect(address)
    }

    /// Creates a client for a static cluster.
    ///
    /// Connections are established when operations are submitted.
    pub fn cluster(config: ClusterConfig) -> Self {
        Self::builder().cluster(config)
    }

    /// Establishes a standalone connection with custom settings.
    pub(crate) fn connect_with(
        address: impl ToSocketAddrs,
        settings: ClientBuilder,
    ) -> Result<Self, ClientError> {
        Ok(Self {
            backend: Backend::Standalone(Connection::connect(address, settings)?),
        })
    }

    /// Creates a cluster client with custom connection settings.
    pub(crate) fn cluster_with(config: ClusterConfig, settings: ClientBuilder) -> Self {
        Self {
            backend: Backend::Cluster(ClusterClient::new(config, settings)),
        }
    }

    /// Returns the cluster configuration, if one is configured.
    pub fn cluster_config(&self) -> Option<&ClusterConfig> {
        match &self.backend {
            Backend::Standalone(_) => None,
            Backend::Cluster(client) => Some(client.cluster()),
        }
    }

    /// Returns the value associated with a key.
    pub fn get(&mut self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>, ClientError> {
        match self.execute_wire(WireOperation::Get { key: key.as_ref() })? {
            Response::Value(value) => Ok(value),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    /// Inserts or replaces the value associated with a key.
    pub fn put(
        &mut self,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
    ) -> Result<(), ClientError> {
        match self.execute_wire(WireOperation::Put {
            key: key.as_ref(),
            value: value.as_ref(),
        })? {
            Response::Stored => Ok(()),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    /// Removes a key, returning whether it existed.
    pub fn delete(&mut self, key: impl AsRef<[u8]>) -> Result<bool, ClientError> {
        match self.execute_wire(WireOperation::Delete { key: key.as_ref() })? {
            Response::Deleted(deleted) => Ok(deleted),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    /// Executes an individual storage operation.
    pub fn execute(&mut self, operation: &Operation) -> Result<Response, ClientError> {
        self.execute_wire(WireOperation::from(operation))
    }

    /// Executes a batch of storage operations.
    ///
    /// Responses preserve the order of the supplied operations.
    /// Large batches are split into bounded wire requests.
    /// Cluster batches execute concurrently across destination nodes.
    ///
    /// Batches are not atomic. A failed operation does not roll
    /// back successful operations, and a connection failure may
    /// leave the execution status of submitted operations unknown.
    pub fn execute_batch(
        &mut self,
        operations: impl AsRef<[Operation]>,
    ) -> Vec<Result<Response, ClientError>> {
        let operations = operations.as_ref();

        match &mut self.backend {
            Backend::Standalone(connection) => connection.execute_batch(operations),
            Backend::Cluster(client) => client.execute_batch(operations),
        }
    }

    /// Dispatches a borrowed operation to the appropriate backend.
    fn execute_wire(&mut self, operation: WireOperation<'_>) -> Result<Response, ClientError> {
        match &mut self.backend {
            Backend::Standalone(connection) => connection.execute_wire(operation),
            Backend::Cluster(client) => client.execute_wire(operation),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    use kata::{Encode, decode};

    use crate::Batch;
    use crate::frame::{read_frame, write_frame};
    use crate::protocol::{MAX_BATCH_LEN, Reply, Request, WireResponse};

    #[test]
    fn rejects_unexpected_response() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut input = Vec::new();

            assert!(read_frame(&mut stream, &mut input).unwrap());

            let reply = Reply::Single(WireResponse::Stored);
            let mut output = [0; 128];

            let length = reply.encode_into(&mut output).unwrap();

            write_frame(&mut stream, &output[..length]).unwrap();
        });

        let mut client = Client::connect(address).unwrap();

        assert!(matches!(
            client.get(b"key"),
            Err(ClientError::UnexpectedResponse)
        ));

        server.join().unwrap();
    }

    #[test]
    fn handles_disconnected_server() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut input = Vec::new();

            assert!(read_frame(&mut stream, &mut input).unwrap());
        });

        let mut client = Client::connect(address).unwrap();

        assert!(matches!(client.get(b"key"), Err(ClientError::Disconnected)));
        assert!(matches!(client.get(b"key"), Err(ClientError::Disconnected)));

        server.join().unwrap();
    }

    #[test]
    fn accepts_string_keys_and_binary_values() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut input = Vec::new();

            assert!(read_frame(&mut stream, &mut input).unwrap());

            let request: Request<'_> = decode(&input).unwrap();

            assert_eq!(
                request,
                Request::Single(WireOperation::Put {
                    key: b"binary",
                    value: &[0x00, 0xFF],
                })
            );

            let reply = Reply::Single(WireResponse::Stored);
            let mut output = [0; 128];

            let length = reply.encode_into(&mut output).unwrap();

            write_frame(&mut stream, &output[..length]).unwrap();
        });

        let mut client = Client::connect(address).unwrap();

        client.put("binary", [0x00, 0xFF]).unwrap();

        server.join().unwrap();
    }

    #[test]
    fn executes_constructed_batch() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut input = Vec::new();

            assert!(read_frame(&mut stream, &mut input).unwrap());

            let request: Request<'_> = decode(&input).unwrap();

            assert_eq!(
                request,
                Request::Batch(vec![
                    WireOperation::Put {
                        key: b"hello",
                        value: b"world",
                    },
                    WireOperation::Get { key: b"hello" },
                ])
            );

            let reply = Reply::Batch(vec![
                WireResponse::Stored,
                WireResponse::Value { value: b"world" },
            ]);

            let mut output = [0; 128];
            let length = reply.encode_into(&mut output).unwrap();

            write_frame(&mut stream, &output[..length]).unwrap();
        });

        let mut client = Client::connect(address).unwrap();

        let batch = Batch::new().put("hello", "world").get("hello");

        let responses: Vec<_> = client
            .execute_batch(&batch)
            .into_iter()
            .map(Result::unwrap)
            .collect();

        assert_eq!(
            responses,
            vec![Response::Stored, Response::Value(Some(b"world".to_vec())),]
        );

        server.join().unwrap();
    }

    #[test]
    fn splits_large_batches() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut input = Vec::new();
            let mut output = vec![0; 4096];

            for expected in [MAX_BATCH_LEN, 1] {
                assert!(read_frame(&mut stream, &mut input).unwrap());

                let request: Request<'_> = decode(&input).unwrap();

                let Request::Batch(operations) = request else {
                    panic!("expected batch request");
                };

                assert_eq!(operations.len(), expected);

                let reply = Reply::Batch((0..expected).map(|_| WireResponse::Missing).collect());

                let length = reply.encode_into(&mut output).unwrap();

                write_frame(&mut stream, &output[..length]).unwrap();
            }
        });

        let mut client = Client::connect(address).unwrap();

        let batch: Batch = (0..MAX_BATCH_LEN + 1)
            .map(|_| Operation::get("key"))
            .collect();

        let responses = client.execute_batch(batch);

        assert_eq!(responses.len(), MAX_BATCH_LEN + 1);

        assert!(
            responses
                .into_iter()
                .all(|response| matches!(response, Ok(Response::Value(None))))
        );

        server.join().unwrap();
    }

    #[test]
    fn preserves_partial_batch_results() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut input = Vec::new();
            let mut output = vec![0; 4096];

            assert!(read_frame(&mut stream, &mut input).unwrap());

            let reply = Reply::Batch((0..MAX_BATCH_LEN).map(|_| WireResponse::Missing).collect());

            let length = reply.encode_into(&mut output).unwrap();

            write_frame(&mut stream, &output[..length]).unwrap();

            assert!(read_frame(&mut stream, &mut input).unwrap());
        });

        let mut client = Client::connect(address).unwrap();

        let batch: Batch = (0..MAX_BATCH_LEN * 2 + 1)
            .map(|_| Operation::get("key"))
            .collect();

        let responses = client.execute_batch(batch);

        assert_eq!(responses.len(), MAX_BATCH_LEN * 2 + 1);

        assert!(
            responses[..MAX_BATCH_LEN]
                .iter()
                .all(|response| matches!(response, Ok(Response::Value(None))))
        );

        assert!(
            responses[MAX_BATCH_LEN..MAX_BATCH_LEN * 2]
                .iter()
                .all(|response| matches!(response, Err(ClientError::Batch(_))))
        );

        assert!(matches!(
            responses.last(),
            Some(Err(ClientError::NotExecuted))
        ));

        server.join().unwrap();
    }

    #[test]
    fn disconnects_after_read_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (release, wait) = mpsc::channel();

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut input = Vec::new();

            assert!(read_frame(&mut stream, &mut input).unwrap());

            // Keep the connection open without returning a response.
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
        });

        let mut client = Client::builder()
            .read_timeout(Duration::from_millis(100))
            .connect(address)
            .unwrap();

        let result = client.get("key");

        release.send(()).unwrap();
        server.join().unwrap();

        assert!(result.unwrap_err().is_timeout());

        assert!(matches!(client.get("key"), Err(ClientError::Disconnected)));
    }

    #[test]
    fn recognizes_nested_timeout_errors() {
        let error = ClientError::Batch(Arc::new(ClientError::Frame(FrameError::Io(
            io::Error::from(io::ErrorKind::WouldBlock),
        ))));

        assert!(error.is_timeout());
        assert!(!ClientError::Disconnected.is_timeout());
        assert!(!ClientError::NotExecuted.is_timeout());
    }
}
