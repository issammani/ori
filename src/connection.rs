//! Persistent TCP connections to individual ori nodes.

use std::io::{BufReader, BufWriter, Write};
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::sync::Arc;

use kata::decode;

use crate::codec::{INITIAL_BUFFER_SIZE, encode};
use crate::frame::{read_frame, write_frame};
use crate::protocol::{MAX_BATCH_LEN, Reply, Request, WireError, WireOperation};
use crate::{ClientError, Operation, Response};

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
    /// Establishes a connection to an ori node.
    pub(crate) fn connect(address: impl ToSocketAddrs) -> Result<Self, ClientError> {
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
