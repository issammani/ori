//! Length-prefixed framing for the wire protocol.

use std::io::{self, Read, Write};

use crate::protocol::VERSION;

/// Size of the fixed frame header in bytes.
pub const HEADER_SIZE: usize = 5;

/// Maximum permitted frame payload in bytes.
pub const MAX_FRAME_SIZE: usize = 8 * 1024 * 1024;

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

/// Validates a payload length before allocating or transmitting
/// its corresponding frame.
fn validate_length(length: usize) -> Result<(), FrameError> {
    if length == 0 || length > MAX_FRAME_SIZE {
        return Err(FrameError::InvalidLength(length));
    }

    Ok(())
}

/// Writes a complete frame containing the supplied payload.
///
/// The payload is written directly without constructing an
/// intermediate buffer containing both header and payload.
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
/// Returns false when the stream closes between frames.
/// A stream closing partway through a frame is treated as
/// an unexpected end of input.
///
/// The version and length are validated before resizing
/// the payload buffer.
pub fn read_frame(reader: &mut impl Read, payload: &mut Vec<u8>) -> Result<bool, FrameError> {
    let mut header = [0; HEADER_SIZE];

    // Read the first byte separately to distinguish a clean
    // stream closure from a truncated frame.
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

    let length = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;

    validate_length(length)?;

    payload.resize(length, 0);
    reader.read_exact(payload)?;

    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn writes_frame_header_and_payload() {
        let mut output = Vec::new();

        write_frame(&mut output, b"hello").unwrap();

        assert_eq!(
            output,
            vec![VERSION, 0, 0, 0, 5, b'h', b'e', b'l', b'l', b'o',]
        );
    }

    #[test]
    fn reads_complete_frame() {
        let mut input = Cursor::new([VERSION, 0, 0, 0, 3, b'a', b'b', b'c']);

        let mut payload = Vec::new();

        assert!(read_frame(&mut input, &mut payload).unwrap());
        assert_eq!(payload, b"abc");
    }

    #[test]
    fn reads_consecutive_frames() {
        let mut output = Vec::new();

        write_frame(&mut output, b"first").unwrap();
        write_frame(&mut output, b"second").unwrap();

        let mut input = Cursor::new(output);
        let mut payload = Vec::new();

        assert!(read_frame(&mut input, &mut payload).unwrap());
        assert_eq!(payload, b"first");

        assert!(read_frame(&mut input, &mut payload).unwrap());
        assert_eq!(payload, b"second");

        assert!(!read_frame(&mut input, &mut payload).unwrap());
    }

    #[test]
    fn reuses_payload_buffer() {
        let mut output = Vec::new();

        write_frame(&mut output, b"hello").unwrap();

        let mut input = Cursor::new(output);
        let mut payload = Vec::with_capacity(1024);
        let pointer = payload.as_ptr();

        assert!(read_frame(&mut input, &mut payload).unwrap());

        assert_eq!(payload.as_ptr(), pointer);
        assert_eq!(payload, b"hello");
    }

    #[test]
    fn rejects_unsupported_version() {
        let mut input = Cursor::new([VERSION + 1, 0, 0, 0, 1, 42]);

        let mut payload = Vec::new();

        assert!(matches!(
            read_frame(&mut input, &mut payload),
            Err(FrameError::UnsupportedVersion(_))
        ));
    }

    #[test]
    fn rejects_empty_frames() {
        let mut output = Vec::new();

        assert!(matches!(
            write_frame(&mut output, b""),
            Err(FrameError::InvalidLength(0))
        ));

        let mut input = Cursor::new([VERSION, 0, 0, 0, 0]);
        let mut payload = Vec::new();

        assert!(matches!(
            read_frame(&mut input, &mut payload),
            Err(FrameError::InvalidLength(0))
        ));
    }

    #[test]
    fn rejects_oversized_frames_before_allocation() {
        let length = (MAX_FRAME_SIZE + 1) as u32;
        let mut header = [0; HEADER_SIZE];

        header[0] = VERSION;
        header[1..].copy_from_slice(&length.to_be_bytes());

        let mut input = Cursor::new(header);
        let mut payload = Vec::new();

        assert!(matches!(
            read_frame(&mut input, &mut payload),
            Err(FrameError::InvalidLength(_))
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
        let mut input = Cursor::new([VERSION, 0, 0, 0, 5, b'a', b'b']);

        let mut payload = Vec::new();

        assert!(matches!(
            read_frame(&mut input, &mut payload),
            Err(FrameError::Io(error))
                if error.kind() == io::ErrorKind::UnexpectedEof
        ));
    }
}
