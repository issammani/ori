//! Shared encoding utilities for wire messages.

use kata::Encode;

use crate::frame::MAX_FRAME_SIZE;

/// Initial capacity of a connection's encoding buffer.
pub(crate) const INITIAL_BUFFER_SIZE: usize = 4096;

/// Encodes a message into a reusable, bounded output buffer.
///
/// The buffer grows only when the codec reports insufficient
/// capacity and never exceeds the maximum frame size.
pub(crate) fn encode<T: Encode>(message: &T, buffer: &mut Vec<u8>) -> Result<usize, kata::Error> {
    loop {
        match message.encode_into(buffer) {
            Ok(length) => return Ok(length),
            Err(kata::Error::BufferTooSmall) if buffer.len() < MAX_FRAME_SIZE => {
                let length = (buffer.len() * 2).clamp(INITIAL_BUFFER_SIZE, MAX_FRAME_SIZE);

                buffer.resize(length, 0);
            }
            Err(error) => return Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kata::decode;

    use crate::protocol::{Reply, Request, WireOperation, WireResponse};

    #[test]
    fn grows_request_buffer() {
        let value = vec![42; 8192];

        let request = Request::Single(WireOperation::Put {
            key: b"key",
            value: &value,
        });

        let mut buffer = vec![0; 16];

        let length = encode(&request, &mut buffer).unwrap();
        let decoded: Request<'_> = decode(&buffer[..length]).unwrap();

        assert_eq!(decoded, request);
    }

    #[test]
    fn grows_reply_buffer() {
        let value = vec![42; 8192];

        let reply = Reply::Single(WireResponse::Value { value: &value });

        let mut buffer = vec![0; 16];

        let length = encode(&reply, &mut buffer).unwrap();
        let decoded: Reply<'_> = decode(&buffer[..length]).unwrap();

        assert_eq!(decoded, reply);
    }
}
