//! Client for communicating with an ori node.

use std::io::{self, BufReader, BufWriter, Write};
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::sync::Arc;

use kata::decode;

use crate::codec::{INITIAL_BUFFER_SIZE, encode};
use crate::frame::{FrameError, read_frame, write_frame};
use crate::protocol::{Reply, Request, WireError, WireOperation};
use crate::{Operation, Response};

/// An error encountered while communicating with a node.
#[derive(Debug)]
pub enum ClientError {
    Io(io::Error),
    Frame(FrameError),
    Codec(kata::Error),
    Remote(WireError),
    UnexpectedResponse,
    Disconnected,

    /// A failure shared by operations in the same batch.
    Batch(Arc<ClientError>),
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

/// A persistent connection to an ori node.
///
/// Requests execute sequentially over the connection.
/// Encoding and decoding buffers are reused between requests.
pub struct Client {
    reader: BufReader<TcpStream>,
    writer: BufWriter<TcpStream>,
    input: Vec<u8>,
    output: Vec<u8>,
    connected: bool,
}

impl Client {
    /// Establishes a connection to an ori node.
    pub fn connect(address: impl ToSocketAddrs) -> Result<Self, ClientError> {
        let stream = TcpStream::connect(address)?;

        stream.set_nodelay(true)?;

        let reader = BufReader::new(stream.try_clone()?);
        let writer = BufWriter::new(stream);

        Ok(Self {
            reader,
            writer,
            input: Vec::new(),
            output: vec![0; INITIAL_BUFFER_SIZE],
            connected: true,
        })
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

    /// Executes a batch of operations in a single request.
    ///
    /// Responses preserve the order of the supplied operations.
    /// Individual operation failures are returned separately
    /// from connection or protocol failures.
    pub fn execute_batch(
        &mut self,
        operations: impl AsRef<[Operation]>,
    ) -> Result<Vec<Result<Response, WireError>>, ClientError> {
        self.execute_wire_batch(
            operations
                .as_ref()
                .iter()
                .map(WireOperation::from)
                .collect(),
        )
    }

    /// Executes a batch without copying its keys or values.
    pub(crate) fn execute_wire_batch(
        &mut self,
        operations: Vec<WireOperation<'_>>,
    ) -> Result<Vec<Result<Response, WireError>>, ClientError> {
        let count = operations.len();

        self.send_batch(operations)?;
        self.receive_batch(count)
    }

    /// Sends a batch without waiting for its response.
    ///
    /// The caller must receive the corresponding reply before
    /// submitting another request on this connection.
    pub(crate) fn send_batch(
        &mut self,
        operations: Vec<WireOperation<'_>>,
    ) -> Result<(), ClientError> {
        self.send(&Request::Batch(operations))
    }

    /// Receives the response to a previously submitted batch.
    pub(crate) fn receive_batch(
        &mut self,
        count: usize,
    ) -> Result<Vec<Result<Response, WireError>>, ClientError> {
        match self.receive()? {
            Reply::Batch(responses) if responses.len() == count => Ok(responses
                .into_iter()
                .map(|response| response.into_owned())
                .collect()),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    /// Executes a borrowed operation without allocating its
    /// key or value on the client side.
    fn execute_wire(&mut self, operation: WireOperation<'_>) -> Result<Response, ClientError> {
        self.send(&Request::Single(operation))?;

        match self.receive()? {
            Reply::Single(response) => Ok(response.into_owned()?),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    /// Encodes and transmits a request.
    ///
    /// Encoding failures leave the connection intact because
    /// no request data has been transmitted.
    fn send(&mut self, request: &Request<'_>) -> Result<(), ClientError> {
        if !self.connected {
            return Err(ClientError::Disconnected);
        }

        let length = encode(request, &mut self.output)?;

        if let Err(error) = self.transmit(length) {
            self.disconnect();

            return Err(error);
        }

        Ok(())
    }

    /// Receives and decodes a reply borrowing from the input buffer.
    fn receive(&mut self) -> Result<Reply<'_>, ClientError> {
        if !self.connected {
            return Err(ClientError::Disconnected);
        }

        match read_frame(&mut self.reader, &mut self.input) {
            Ok(true) => {}
            Ok(false) => {
                self.disconnect();

                return Err(ClientError::Disconnected);
            }
            Err(error) => {
                self.disconnect();

                return Err(error.into());
            }
        }

        match decode(&self.input) {
            Ok(reply) => Ok(reply),
            Err(error) => {
                self.connected = false;

                let _ = self.reader.get_ref().shutdown(Shutdown::Both);

                Err(error.into())
            }
        }
    }

    /// Transfers a complete request frame.
    fn transmit(&mut self, length: usize) -> Result<(), ClientError> {
        write_frame(&mut self.writer, &self.output[..length])?;

        self.writer.flush()?;

        Ok(())
    }

    /// Closes a connection whose protocol state is no longer reliable.
    fn disconnect(&mut self) {
        self.connected = false;

        let _ = self.reader.get_ref().shutdown(Shutdown::Both);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::thread;

    use kata::Encode;

    use crate::Batch;
    use crate::protocol::WireResponse;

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

        let responses = client.execute_batch(&batch).unwrap();

        assert_eq!(
            responses,
            vec![
                Ok(Response::Stored),
                Ok(Response::Value(Some(b"world".to_vec()))),
            ]
        );

        server.join().unwrap();
    }
}
