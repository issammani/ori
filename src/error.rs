//! Error formatting and source chaining.

use std::error::Error;
use std::fmt;

use crate::frame::{FrameError, MAX_FRAME_SIZE};
use crate::protocol::{VERSION, WireError};
use crate::{ClientError, ClusterError, ServerError, WorkerError};

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "network error: {error}"),
            Self::Frame(error) => write!(f, "frame error: {error}"),
            Self::Codec(error) => write!(f, "codec error: {error:?}"),
            Self::Remote(error) => write!(f, "remote error: {error}"),
            Self::UnexpectedResponse => f.write_str("unexpected response from node"),
            Self::Disconnected => f.write_str("connection closed"),
            Self::NotExecuted => f.write_str("operation was not submitted"),
            Self::Batch(error) => write!(f, "batch operation failed: {error}"),
        }
    }
}

impl Error for ClientError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Frame(error) => Some(error),
            Self::Remote(error) => Some(error),
            Self::Batch(error) => Some(error.as_ref()),
            _ => None,
        }
    }
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "network error: {error}"),
            Self::Frame(error) => write!(f, "frame error: {error}"),
            Self::Codec(error) => write!(f, "codec error: {error:?}"),
        }
    }
}

impl Error for ServerError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Frame(error) => Some(error),
            Self::Codec(_) => None,
        }
    }
}

impl fmt::Display for ClusterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyCluster => f.write_str("cluster must contain at least one node"),
            Self::DuplicateNode(id) => {
                write!(f, "duplicate node identity: {id}")
            }
            Self::DuplicateAddress(address) => {
                write!(f, "duplicate node address: {address}")
            }
            Self::InvalidAssignmentCount => {
                f.write_str("shard assignment count must match shard count")
            }
            Self::UnknownNode(id) => {
                write!(f, "unknown cluster node: {id}")
            }
            Self::InvalidShardCount => f.write_str("shard count must be greater than zero"),
            Self::InvalidAddress(id) => {
                write!(f, "invalid socket address for node: {id}")
            }
        }
    }
}

impl Error for ClusterError {}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "frame I/O error: {error}"),
            Self::UnsupportedVersion(version) => {
                write!(
                    f,
                    "unsupported protocol version: {version}, expected {VERSION}"
                )
            }
            Self::InvalidLength(length) => {
                write!(
                    f,
                    "invalid frame length: {length}, expected 1..={MAX_FRAME_SIZE}"
                )
            }
        }
    }
}

impl Error for FrameError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl fmt::Display for WorkerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownShard => f.write_str("shard is not owned by worker"),
            Self::Disconnected => f.write_str("storage worker disconnected"),
        }
    }
}

impl Error for WorkerError {}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownShard => f.write_str("shard is not owned by node"),
            Self::Unavailable => f.write_str("storage worker unavailable"),
        }
    }
}

impl Error for WireError {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;
    use std::sync::Arc;

    #[test]
    fn formats_cluster_errors() {
        assert_eq!(
            ClusterError::UnknownNode(42).to_string(),
            "unknown cluster node: 42"
        );
    }

    #[test]
    fn preserves_nested_error_sources() {
        let error = ClientError::Frame(FrameError::Io(io::Error::new(
            io::ErrorKind::ConnectionReset,
            "connection reset",
        )));

        let frame = error.source().unwrap();
        let io = frame.source().unwrap();

        assert!(frame.is::<FrameError>());
        assert!(io.is::<io::Error>());
        assert!(io.source().is_none());
    }

    #[test]
    fn preserves_shared_batch_error_sources() {
        let error = ClientError::Batch(Arc::new(ClientError::Disconnected));

        let source = error.source().unwrap();

        assert!(matches!(
            source.downcast_ref::<ClientError>(),
            Some(ClientError::Disconnected)
        ));

        assert_eq!(
            error.to_string(),
            "batch operation failed: connection closed"
        );
    }

    #[test]
    fn preserves_remote_error_sources() {
        let error = ClientError::Remote(WireError::UnknownShard);

        assert!(matches!(
            error.source().unwrap().downcast_ref::<WireError>(),
            Some(WireError::UnknownShard)
        ));
    }
}
