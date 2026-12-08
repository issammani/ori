//! Persistent TCP connections to individual ori nodes.

use std::io::{self, BufReader, BufWriter, Write};
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::Duration;

use kata::decode;

use crate::codec::{INITIAL_BUFFER_SIZE, encode};
use crate::frame::{read_frame, write_frame};
use crate::protocol::{MAX_BATCH_LEN, Reply, Request, WireError, WireOperation};
use crate::{ClientBuilder, ClientError, Operation, Response};

/// A persistent connection to an ori node.
///
/// Requests execute sequentially over the connection.
/// Encoding and decoding buffers are reused between requests.
pub(crate) struct Connection {
    reader: BufReader<TcpStream>,
    writer: BufWriter<TcpStream>,
    input: Vec<u8>,
    output: Vec<u8>,
    connected: bool,
}

impl Connection {
    /// Establishes a connection using the supplied settings.
    pub(crate) fn connect(
        address: impl ToSocketAddrs,
        settings: ClientBuilder,
    ) -> Result<Self, ClientError> {
        validate_timeouts(settings)?;

        let stream = connect_stream(address, settings.connect_timeout)?;

        stream.set_nodelay(true)?;
        stream.set_read_timeout(settings.read_timeout)?;
        stream.set_write_timeout(settings.write_timeout)?;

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

    /// Executes a borrowed operation without allocating its
    /// key or value on the client side.
    pub(crate) fn execute_wire(
        &mut self,
        operation: WireOperation<'_>,
    ) -> Result<Response, ClientError> {
        self.send(&Request::Single(operation))?;

        match self.receive()? {
            Reply::Single(response) => Ok(response.into_owned()?),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    /// Executes operations in bounded requests while preserving
    /// response order and partial results.
    pub(crate) fn execute_batch(
        &mut self,
        operations: &[Operation],
    ) -> Vec<Result<Response, ClientError>> {
        let mut responses = Vec::with_capacity(operations.len());

        for chunk in operations.chunks(MAX_BATCH_LEN) {
            let wire = chunk.iter().map(WireOperation::from).collect();

            match self.execute_wire_batch(wire) {
                Ok(results) => {
                    responses.extend(
                        results
                            .into_iter()
                            .map(|result| result.map_err(ClientError::from)),
                    );
                }
                Err(error) => {
                    let error = Arc::new(error);

                    responses.extend(
                        (0..chunk.len()).map(|_| Err(ClientError::Batch(Arc::clone(&error)))),
                    );

                    // Subsequent requests are not submitted after a failure.
                    responses.resize_with(operations.len(), || Err(ClientError::NotExecuted));

                    break;
                }
            }
        }

        responses
    }

    /// Executes a batch without copying its keys or values.
    fn execute_wire_batch(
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

/// Validates timeout settings before establishing a connection.
fn validate_timeouts(settings: ClientBuilder) -> io::Result<()> {
    for timeout in [
        settings.connect_timeout,
        settings.read_timeout,
        settings.write_timeout,
    ]
    .into_iter()
    .flatten()
    {
        if timeout.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "timeouts must be greater than zero",
            ));
        }
    }

    Ok(())
}

/// Connects to the first reachable resolved socket address.
///
/// Each address receives its own connection timeout.
fn connect_stream(address: impl ToSocketAddrs, timeout: Option<Duration>) -> io::Result<TcpStream> {
    let Some(timeout) = timeout else {
        return TcpStream::connect(address);
    };

    let mut last_error = None;

    for address in address.to_socket_addrs()? {
        match TcpStream::connect_timeout(&address, timeout) {
            Ok(stream) => return Ok(stream),
            Err(error) => last_error = Some(error),
        }
    }

    Err(last_error.unwrap_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "address resolved to no socket addresses",
        )
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    #[test]
    fn applies_socket_timeouts() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();

        let settings = ClientBuilder::new()
            .read_timeout(Duration::from_secs(2))
            .write_timeout(Duration::from_secs(3));

        let connection = Connection::connect(listener.local_addr().unwrap(), settings).unwrap();

        assert_eq!(
            connection.reader.get_ref().read_timeout().unwrap(),
            Some(Duration::from_secs(2))
        );

        assert_eq!(
            connection.writer.get_ref().write_timeout().unwrap(),
            Some(Duration::from_secs(3))
        );
    }

    #[test]
    fn disables_socket_timeouts() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();

        let settings = ClientBuilder::new()
            .connect_timeout(None)
            .request_timeout(None);

        let connection = Connection::connect(listener.local_addr().unwrap(), settings).unwrap();

        assert_eq!(connection.reader.get_ref().read_timeout().unwrap(), None);

        assert_eq!(connection.writer.get_ref().write_timeout().unwrap(), None);
    }

    #[test]
    fn rejects_zero_timeouts() {
        let settings = ClientBuilder::new().connect_timeout(Duration::ZERO);

        let result = Connection::connect("127.0.0.1:0", settings);

        assert!(matches!(
            result,
            Err(ClientError::Io(error))
                if error.kind() == io::ErrorKind::InvalidInput
        ));
    }
}
