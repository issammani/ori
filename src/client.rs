//! Client for communicating with an ori node.

use std::io::{self, BufReader, BufWriter, Write};
use std::net::{Shutdown, TcpStream, ToSocketAddrs};

use kata::{Encode, decode};

use crate::frame::{FrameError, MAX_FRAME_SIZE, read_frame, write_frame};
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
            output: vec![0; 4096],
            connected: true,
        })
    }

    /// Returns the value associated with a key.
    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, ClientError> {
        match self.execute_wire(WireOperation::Get { key })? {
            Response::Value(value) => Ok(value),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    /// Inserts or replaces the value associated with a key.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), ClientError> {
        match self.execute_wire(WireOperation::Put { key, value })? {
            Response::Stored => Ok(()),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    /// Removes a key, returning whether it existed.
    pub fn delete(&mut self, key: &[u8]) -> Result<bool, ClientError> {
        match self.execute_wire(WireOperation::Delete { key })? {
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
        operations: &[Operation],
    ) -> Result<Vec<Result<Response, WireError>>, ClientError> {
        let request = Request::Batch(operations.iter().map(WireOperation::from).collect());

        match self.exchange(&request)? {
            Reply::Batch(responses) if responses.len() == operations.len() => Ok(responses
                .into_iter()
                .map(|response| response.into_owned())
                .collect()),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    /// Executes a borrowed operation without allocating its
    /// key or value on the client side.
    fn execute_wire(&mut self, operation: WireOperation<'_>) -> Result<Response, ClientError> {
        let request = Request::Single(operation);

        match self.exchange(&request)? {
            Reply::Single(response) => Ok(response.into_owned()?),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    /// Sends a request and receives its corresponding reply.
    ///
    /// The decoded reply borrows from the receive buffer until
    /// the caller converts it into an owned response.
    fn exchange(&mut self, request: &Request<'_>) -> Result<Reply<'_>, ClientError> {
        if !self.connected {
            return Err(ClientError::Disconnected);
        }

        let length = encode_request(request, &mut self.output)?;

        if let Err(error) = self.transmit(length) {
            self.connected = false;

            let _ = self.reader.get_ref().shutdown(Shutdown::Both);

            return Err(error);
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

    /// Transfers a complete request and reads its response frame.
    fn transmit(&mut self, length: usize) -> Result<(), ClientError> {
        write_frame(&mut self.writer, &self.output[..length])?;

        self.writer.flush()?;

        if !read_frame(&mut self.reader, &mut self.input)? {
            return Err(ClientError::Disconnected);
        }

        Ok(())
    }
}

/// Encodes a request into a reusable, bounded output buffer.
fn encode_request(request: &Request<'_>, buffer: &mut Vec<u8>) -> Result<usize, ClientError> {
    loop {
        match request.encode_into(buffer) {
            Ok(length) => return Ok(length),
            Err(kata::Error::BufferTooSmall) if buffer.len() < MAX_FRAME_SIZE => {
                let length = (buffer.len() * 2).clamp(4096, MAX_FRAME_SIZE);

                buffer.resize(length, 0);
            }
            Err(error) => return Err(error.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::thread;

    use crate::protocol::WireResponse;

    #[test]
    fn grows_request_buffer() {
        let value = vec![42; 8192];

        let request = Request::Single(WireOperation::Put {
            key: b"key",
            value: &value,
        });

        let mut buffer = vec![0; 16];

        let length = encode_request(&request, &mut buffer).unwrap();
        let decoded: Request<'_> = decode(&buffer[..length]).unwrap();

        assert_eq!(decoded, request);
    }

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
}
