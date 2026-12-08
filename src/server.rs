//! TCP server for executing remote storage operations.

use std::io::{self, BufReader, BufWriter, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::num::NonZeroU32;
use std::sync::Arc;
use std::thread;

use kata::decode;

use crate::codec::{INITIAL_BUFFER_SIZE, encode};
use crate::frame::{FrameError, read_frame, write_frame};
use crate::node::Node;
use crate::protocol::{Reply, Request, WireError, WireResponse};
use crate::{ClusterConfig, NodeId, Response, ServerBuilder, WorkerError};

/// An error encountered while serving a connection.
#[derive(Debug)]
pub enum ServerError {
    Io(io::Error),
    Frame(FrameError),
    Codec(kata::Error),
}

impl From<io::Error> for ServerError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<FrameError> for ServerError {
    fn from(error: FrameError) -> Self {
        Self::Frame(error)
    }
}

impl From<kata::Error> for ServerError {
    fn from(error: kata::Error) -> Self {
        Self::Codec(error)
    }
}

/// A TCP server owning a collection of local storage workers.
///
/// A standalone server owns every shard. A cluster server
/// owns only the shards assigned to its node identity.
pub struct Server {
    listener: TcpListener,
    node: Arc<Node>,
}

impl Server {
    /// Creates a builder for configuring a server.
    pub fn builder() -> ServerBuilder {
        ServerBuilder::new()
    }

    /// Binds a standalone server using the default configuration.
    pub fn bind(address: impl ToSocketAddrs) -> io::Result<Self> {
        Self::builder().address(address).build()
    }

    /// Binds a cluster node using the default worker configuration.
    pub fn cluster(cluster: &ClusterConfig, id: NodeId) -> io::Result<Self> {
        Self::builder().cluster(cluster, id).build()
    }

    /// Binds a standalone server and starts its storage workers.
    pub(crate) fn bind_standalone(
        address: impl ToSocketAddrs,
        shard_count: NonZeroU32,
        worker_count: NonZeroU32,
        queue_capacity: usize,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind(address)?;

        let node = Arc::new(Node::new(shard_count, worker_count, queue_capacity));

        Ok(Self { listener, node })
    }

    /// Binds a cluster node using its configured network address
    /// and assigned shards.
    pub(crate) fn bind_cluster(
        cluster: &ClusterConfig,
        id: NodeId,
        worker_count: NonZeroU32,
        queue_capacity: usize,
    ) -> io::Result<Self> {
        let config = cluster.node(id).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unknown cluster node: {id}"),
            )
        })?;

        let listener = TcpListener::bind(config.address)?;

        let node = Arc::new(Node::with_shards(
            cluster.shard_count(),
            cluster.shards_for(id).collect(),
            worker_count,
            queue_capacity,
        ));

        Ok(Self { listener, node })
    }

    /// Returns the address on which the server is listening.
    pub fn local_addr(&self) -> io::Result<std::net::SocketAddr> {
        self.listener.local_addr()
    }

    /// Accepts and serves incoming connections.
    ///
    /// Each connection is handled independently and processes
    /// requests sequentially.
    pub fn run(self) -> io::Result<()> {
        loop {
            let (stream, _) = match self.listener.accept() {
                Ok(connection) => connection,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {
                    continue;
                }
                Err(error) => return Err(error),
            };

            let node = Arc::clone(&self.node);

            thread::spawn(move || {
                let _ = serve_connection(stream, &node);
            });
        }
    }
}

/// Converts an execution result into a borrowed wire response.
fn wire_response(response: &Result<Response, WorkerError>) -> WireResponse<'_> {
    match response {
        Ok(response) => WireResponse::from(response),
        Err(error) => WireResponse::Error(WireError::from(*error)),
    }
}

/// Processes one connection until closure or protocol failure.
fn serve_connection(stream: TcpStream, node: &Node) -> Result<(), ServerError> {
    stream.set_nodelay(true)?;

    let mut reader = BufReader::new(&stream);
    let mut writer = BufWriter::new(&stream);

    let mut input = Vec::new();
    let mut output = vec![0; INITIAL_BUFFER_SIZE];

    while read_frame(&mut reader, &mut input)? {
        let request: Request<'_> = decode(&input)?;

        let length = match request {
            Request::Single(operation) => {
                let response = node.execute(operation);
                let reply = Reply::Single(wire_response(&response));

                encode(&reply, &mut output)?
            }
            Request::Batch(operations) => {
                let responses = node.execute_batch(operations);

                let reply = Reply::Batch(responses.iter().map(wire_response).collect());

                encode(&reply, &mut output)?
            }
        };

        write_frame(&mut writer, &output[..length])?;
        writer.flush()?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use kata::Encode;

    use crate::protocol::WireOperation;

    #[test]
    fn binds_with_default_configuration() {
        let server = Server::bind("127.0.0.1:0").unwrap();

        assert_ne!(server.local_addr().unwrap().port(), 0);
    }

    #[test]
    fn serves_requests_over_tcp() {
        let server = Server::builder()
            .address("127.0.0.1:0")
            .shards(16)
            .workers(4)
            .queue_capacity(16)
            .build()
            .unwrap();

        let address = server.local_addr().unwrap();

        let handle = thread::spawn(move || {
            let (stream, _) = server.listener.accept().unwrap();

            serve_connection(stream, &server.node).unwrap();
        });

        let mut stream = TcpStream::connect(address).unwrap();

        stream.set_nodelay(true).unwrap();

        let request = Request::Batch(vec![
            WireOperation::Put {
                key: b"key",
                value: b"value",
            },
            WireOperation::Get { key: b"key" },
            WireOperation::Delete { key: b"key" },
            WireOperation::Get { key: b"key" },
        ]);

        let mut output = [0; 1024];
        let length = request.encode_into(&mut output).unwrap();

        write_frame(&mut stream, &output[..length]).unwrap();

        let mut input = Vec::new();

        assert!(read_frame(&mut stream, &mut input).unwrap());

        let reply: Reply<'_> = decode(&input).unwrap();

        assert_eq!(
            reply,
            Reply::Batch(vec![
                WireResponse::Stored,
                WireResponse::Value { value: b"value" },
                WireResponse::Deleted(true),
                WireResponse::Missing,
            ])
        );

        drop(stream);

        handle.join().unwrap();
    }
}
