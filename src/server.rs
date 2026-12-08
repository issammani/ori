//! TCP server for executing remote storage operations.

use std::io::{self, BufReader, BufWriter, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::num::NonZeroU32;
use std::sync::Arc;
use std::thread;

use kata::{Encode, decode};

use crate::frame::{FrameError, MAX_FRAME_SIZE, read_frame, write_frame};
use crate::protocol::{Reply, Request, WireError, WireOperation, WireResponse};
use crate::{Response, RoutedOperation, Shard, Worker, WorkerError, shard_for};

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

/// The local execution state shared by connection threads.
///
/// Workers own their assigned shards. Sharing this state
/// provides access to worker handles, not their storage.
struct Node {
    shard_count: NonZeroU32,
    workers: Vec<Worker>,
}

impl Node {
    fn new(shard_count: NonZeroU32, worker_count: NonZeroU32, queue_capacity: usize) -> Self {
        let worker_count = worker_count.get().min(shard_count.get());

        let mut assignments: Vec<Vec<Shard>> = (0..worker_count).map(|_| Vec::new()).collect();

        for id in 0..shard_count.get() {
            let worker = (id % worker_count) as usize;

            assignments[worker].push(Shard::new(id));
        }

        let workers = assignments
            .into_iter()
            .map(|shards| Worker::spawn(shards, queue_capacity))
            .collect();

        Self {
            shard_count,
            workers,
        }
    }

    /// Executes an operation on the worker owning its shard.
    fn execute(&self, operation: WireOperation<'_>) -> Result<Response, WorkerError> {
        let shard = shard_for(operation.key(), self.shard_count);
        let worker = shard as usize % self.workers.len();

        self.workers[worker].execute(shard, operation.into_owned())
    }

    /// Groups operations by worker and restores response order
    /// after executing the resulting worker-local batches.
    fn execute_batch(
        &self,
        operations: Vec<WireOperation<'_>>,
    ) -> Vec<Result<Response, WorkerError>> {
        let count = operations.len();

        let mut groups: Vec<Vec<(usize, RoutedOperation)>> =
            (0..self.workers.len()).map(|_| Vec::new()).collect();

        for (index, operation) in operations.into_iter().enumerate() {
            let shard = shard_for(operation.key(), self.shard_count);
            let worker = shard as usize % self.workers.len();

            groups[worker].push((
                index,
                RoutedOperation {
                    shard,
                    operation: operation.into_owned(),
                },
            ));
        }

        let mut responses: Vec<Result<Response, WorkerError>> =
            (0..count).map(|_| Err(WorkerError::Disconnected)).collect();

        for (worker, group) in self.workers.iter().zip(groups) {
            if group.is_empty() {
                continue;
            }

            let (indices, operations): (Vec<_>, Vec<_>) = group.into_iter().unzip();

            if let Ok(results) = worker.execute_batch(operations) {
                for (index, result) in indices.into_iter().zip(results) {
                    responses[index] = result;
                }
            }
        }

        responses
    }
}

/// A TCP server owning a collection of local storage workers.
///
/// All shards currently reside on the same node. Cluster
/// membership and remote shard ownership are handled separately.
pub struct Server {
    listener: TcpListener,
    node: Arc<Node>,
}

impl Server {
    /// Binds a server and starts its storage workers.
    pub fn bind(
        address: impl ToSocketAddrs,
        shard_count: NonZeroU32,
        worker_count: NonZeroU32,
        queue_capacity: usize,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind(address)?;

        let node = Arc::new(Node::new(shard_count, worker_count, queue_capacity));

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

/// Encodes a reply into a reusable, bounded output buffer.
///
/// The buffer grows only when the codec reports insufficient
/// capacity and never exceeds the maximum frame size.
fn encode_reply(reply: &Reply<'_>, buffer: &mut Vec<u8>) -> Result<usize, ServerError> {
    loop {
        match reply.encode_into(buffer) {
            Ok(length) => return Ok(length),
            Err(kata::Error::BufferTooSmall) if buffer.len() < MAX_FRAME_SIZE => {
                let length = (buffer.len() * 2).clamp(4096, MAX_FRAME_SIZE);
                buffer.resize(length, 0);
            }
            Err(error) => return Err(error.into()),
        }
    }
}

/// Processes one connection until closure or protocol failure.
fn serve_connection(stream: TcpStream, node: &Node) -> Result<(), ServerError> {
    stream.set_nodelay(true)?;

    let mut reader = BufReader::new(&stream);
    let mut writer = BufWriter::new(&stream);

    let mut input = Vec::new();
    let mut output = vec![0; 4096];

    while read_frame(&mut reader, &mut input)? {
        let request: Request<'_> = decode(&input)?;

        let length = match request {
            Request::Single(operation) => {
                let response = node.execute(operation);
                let reply = Reply::Single(wire_response(&response));

                encode_reply(&reply, &mut output)?
            }
            Request::Batch(operations) => {
                let responses = node.execute_batch(operations);

                let reply = Reply::Batch(responses.iter().map(wire_response).collect());

                encode_reply(&reply, &mut output)?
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

    #[test]
    fn routes_operations_to_local_workers() {
        let node = Node::new(
            NonZeroU32::new(16).unwrap(),
            NonZeroU32::new(4).unwrap(),
            16,
        );

        assert_eq!(
            node.execute(WireOperation::Put {
                key: b"key",
                value: b"value",
            }),
            Ok(Response::Stored)
        );

        assert_eq!(
            node.execute(WireOperation::Get { key: b"key" }),
            Ok(Response::Value(Some(b"value".to_vec())))
        );

        assert_eq!(
            node.execute(WireOperation::Delete { key: b"key" }),
            Ok(Response::Deleted(true))
        );
    }

    #[test]
    fn preserves_batch_response_order() {
        let node = Node::new(
            NonZeroU32::new(16).unwrap(),
            NonZeroU32::new(4).unwrap(),
            16,
        );

        let responses = node.execute_batch(vec![
            WireOperation::Put {
                key: b"hello",
                value: b"first",
            },
            WireOperation::Put {
                key: b"foobar",
                value: b"second",
            },
            WireOperation::Get { key: b"foobar" },
            WireOperation::Get { key: b"hello" },
            WireOperation::Delete { key: b"foobar" },
            WireOperation::Get { key: b"foobar" },
        ]);

        assert_eq!(
            responses,
            vec![
                Ok(Response::Stored),
                Ok(Response::Stored),
                Ok(Response::Value(Some(b"second".to_vec()))),
                Ok(Response::Value(Some(b"first".to_vec()))),
                Ok(Response::Deleted(true)),
                Ok(Response::Value(None)),
            ]
        );
    }

    #[test]
    fn grows_reply_buffer() {
        let value = vec![42; 8192];

        let reply = Reply::Single(WireResponse::Value { value: &value });

        let mut buffer = vec![0; 16];

        let length = encode_reply(&reply, &mut buffer).unwrap();
        let decoded: Reply<'_> = decode(&buffer[..length]).unwrap();

        assert_eq!(decoded, reply);
    }

    #[test]
    fn serves_requests_over_tcp() {
        let server = Server::bind(
            "127.0.0.1:0",
            NonZeroU32::new(16).unwrap(),
            NonZeroU32::new(4).unwrap(),
            16,
        )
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
