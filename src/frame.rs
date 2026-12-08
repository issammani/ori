//! Length-prefixed framing for wire messages.

use std::io::{self, Read, Write};

use crate::protocol::{MAX_BATCH_LEN, MAX_KEY_LEN, MAX_VALUE_LEN, VERSION};

/// Size of the version and payload length header.
pub const HEADER_SIZE: usize = 5;

/// Maximum encoded overhead reserved for an individual operation.
///
/// Covers operation tags, length prefixes and byte alignment.
const OPERATION_OVERHEAD: usize = 16;

/// Maximum encoded overhead reserved for a batch envelope.
const BATCH_OVERHEAD: usize = 16;

/// Maximum permitted frame payload.
///
/// Derived from the largest possible batch of PUT operations.
/// This also accommodates the largest possible batch of GET
/// responses.
pub const MAX_FRAME_SIZE: usize =
    BATCH_OVERHEAD + MAX_BATCH_LEN * (MAX_KEY_LEN + MAX_VALUE_LEN + OPERATION_OVERHEAD);

/// An error encountered while reading or writing a frame.
#[derive(Debug)]
pub enum FrameError {
    Io(io::Error),
    UnsupportedVersion(u8),
    InvalidLength(usize),
}

impl From<io::Error> for FrameError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// Validates a frame length before allocation or transmission.
fn validate_length(length: usize) -> Result<(), FrameError> {
    if length == 0 || length > MAX_FRAME_SIZE {
        return Err(FrameError::InvalidLength(length));
    }

    Ok(())
}

/// Writes a complete versioned frame.
pub fn write_frame(writer: &mut impl Write, payload: &[u8]) -> Result<(), FrameError> {
    validate_length(payload.len())?;

    let mut header = [0; HEADER_SIZE];

    header[0] = VERSION;
    header[1..].copy_from_slice(&(payload.len() as u32).to_be_bytes());

    writer.write_all(&header)?;
    writer.write_all(payload)?;

    Ok(())
}

/// Reads a complete frame into a reusable payload buffer.
///
/// Returns `false` when the stream closes before a new frame
/// begins. A partially received frame is treated as an error.
pub fn read_frame(reader: &mut impl Read, payload: &mut Vec<u8>) -> Result<bool, FrameError> {
    let mut header = [0; HEADER_SIZE];

    loop {
        match reader.read(&mut header[..1]) {
            Ok(0) => {
                payload.clear();

                return Ok(false);
            }
            Ok(_) => break,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {
                continue;
            }
            Err(error) => return Err(error.into()),
        }
    }

    reader.read_exact(&mut header[1..])?;

    if header[0] != VERSION {
        return Err(FrameError::UnsupportedVersion(header[0]));
    }

    let length = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;

    validate_length(length)?;

    payload.resize(length, 0);

    reader.read_exact(payload)?;

    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    use crate::codec::{INITIAL_BUFFER_SIZE, encode};
    use crate::protocol::{Reply, Request, WireOperation, WireResponse};

    #[test]
    fn writes_frame_header_and_payload() {
        let mut output = Vec::new();

        write_frame(&mut output, b"hello").unwrap();

        assert_eq!(output, [VERSION, 0, 0, 0, 5, b'h', b'e', b'l', b'l', b'o']);
    }

    #[test]
    fn reads_complete_frame() {
        let mut input = Cursor::new([VERSION, 0, 0, 0, 3, 1, 2, 3]);

        let mut payload = Vec::new();

        assert!(read_frame(&mut input, &mut payload).unwrap());
        assert_eq!(payload, vec![1, 2, 3]);
    }

    #[test]
    fn reads_consecutive_frames() {
        let mut input = Vec::new();

        write_frame(&mut input, b"first").unwrap();
        write_frame(&mut input, b"second").unwrap();

        let mut reader = Cursor::new(input);
        let mut payload = Vec::new();

        assert!(read_frame(&mut reader, &mut payload).unwrap());
        assert_eq!(payload, b"first");

        assert!(read_frame(&mut reader, &mut payload).unwrap());
        assert_eq!(payload, b"second");

        assert!(!read_frame(&mut reader, &mut payload).unwrap());
        assert!(payload.is_empty());
    }

    #[test]
    fn reuses_payload_buffer() {
        let mut input = Vec::new();

        write_frame(&mut input, b"first").unwrap();
        write_frame(&mut input, b"two").unwrap();

        let mut reader = Cursor::new(input);
        let mut payload = Vec::with_capacity(128);

        let capacity = payload.capacity();

        assert!(read_frame(&mut reader, &mut payload).unwrap());
        assert!(read_frame(&mut reader, &mut payload).unwrap());

        assert_eq!(payload, b"two");
        assert_eq!(payload.capacity(), capacity);
    }

    #[test]
    fn rejects_unsupported_version() {
        let mut input = Cursor::new([VERSION.wrapping_add(1), 0, 0, 0, 1, 42]);

        let mut payload = Vec::new();

        assert!(matches!(
            read_frame(&mut input, &mut payload),
            Err(FrameError::UnsupportedVersion(_))
        ));
    }

    #[test]
    fn rejects_empty_frames() {
        let mut input = Cursor::new([VERSION, 0, 0, 0, 0]);
        let mut payload = Vec::new();

        assert!(matches!(
            read_frame(&mut input, &mut payload),
            Err(FrameError::InvalidLength(0))
        ));

        assert!(matches!(
            write_frame(&mut Vec::new(), &[]),
            Err(FrameError::InvalidLength(0))
        ));
    }

    #[test]
    fn rejects_oversized_frames_before_allocation() {
        let length = MAX_FRAME_SIZE + 1;

        let mut header = [0; HEADER_SIZE];

        header[0] = VERSION;
        header[1..].copy_from_slice(&(length as u32).to_be_bytes());

        let mut input = Cursor::new(header);
        let mut payload = Vec::new();

        assert!(matches!(
            read_frame(&mut input, &mut payload),
            Err(FrameError::InvalidLength(size)) if size == length
        ));

        assert_eq!(payload.capacity(), 0);
    }

    #[test]
    fn rejects_oversized_payloads_before_writing() {
        let payload = vec![0; MAX_FRAME_SIZE + 1];
        let mut output = Vec::new();

        assert!(matches!(
            write_frame(&mut output, &payload),
            Err(FrameError::InvalidLength(_))
        ));

        assert!(output.is_empty());
    }

    #[test]
    fn rejects_truncated_header() {
        let mut input = Cursor::new([VERSION, 0, 0]);
        let mut payload = Vec::new();

        assert!(matches!(
            read_frame(&mut input, &mut payload),
            Err(FrameError::Io(error))
                if error.kind() == io::ErrorKind::UnexpectedEof
        ));
    }

    #[test]
    fn rejects_truncated_payload() {
        let mut input = Cursor::new([VERSION, 0, 0, 0, 4, 1, 2]);

        let mut payload = Vec::new();

        assert!(matches!(
            read_frame(&mut input, &mut payload),
            Err(FrameError::Io(error))
                if error.kind() == io::ErrorKind::UnexpectedEof
        ));
    }

    #[test]
    fn accommodates_maximum_batch_request() {
        let key = vec![0; MAX_KEY_LEN];
        let value = vec![0; MAX_VALUE_LEN];

        let request = Request::Batch(
            (0..MAX_BATCH_LEN)
                .map(|_| WireOperation::Put {
                    key: &key,
                    value: &value,
                })
                .collect(),
        );

        let mut output = vec![0; INITIAL_BUFFER_SIZE];

        let length = encode(&request, &mut output).unwrap();

        assert!(validate_length(length).is_ok());
    }

    #[test]
    fn accommodates_maximum_batch_reply() {
        let value = vec![0; MAX_VALUE_LEN];

        let reply = Reply::Batch(
            (0..MAX_BATCH_LEN)
                .map(|_| WireResponse::Value { value: &value })
                .collect(),
        );

        let mut output = vec![0; INITIAL_BUFFER_SIZE];

        let length = encode(&reply, &mut output).unwrap();

        assert!(validate_length(length).is_ok());
    }
}
