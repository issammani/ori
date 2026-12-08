//! Binary messages exchanged between clients and nodes.

use kata::{Decode, Encode};

use crate::{Operation, Response, WorkerError};

/// Identifies the current wire protocol version.
pub const VERSION: u8 = 1;

/// Maximum supported key length in bytes.
pub const MAX_KEY_LEN: usize = 255;

/// Maximum supported value length in bytes.
pub const MAX_VALUE_LEN: usize = 65535;

/// Maximum number of operations in a batch.
pub const MAX_BATCH_LEN: usize = 1024;

/// An operation encoded for transmission over the network.
///
/// Decoded keys and values borrow directly from the input
/// buffer. Ownership is acquired only when an operation
/// is transferred to a storage worker.
#[derive(Debug, PartialEq, Eq, Encode, Decode)]
pub enum WireOperation<'a> {
    Get {
        #[kata(max_len = 255)]
        key: &'a [u8],
    },
    Put {
        #[kata(max_len = 255)]
        key: &'a [u8],
        #[kata(max_len = 65535)]
        value: &'a [u8],
    },
    Delete {
        #[kata(max_len = 255)]
        key: &'a [u8],
    },
}

impl WireOperation<'_> {
    /// Returns the key used to determine shard ownership.
    pub fn key(&self) -> &[u8] {
        match self {
            Self::Get { key } | Self::Put { key, .. } | Self::Delete { key } => key,
        }
    }

    /// Converts a borrowed wire operation into an owned
    /// operation suitable for worker execution.
    pub fn into_owned(self) -> Operation {
        match self {
            Self::Get { key } => Operation::Get { key: key.to_vec() },
            Self::Put { key, value } => Operation::Put {
                key: key.to_vec(),
                value: value.to_vec(),
            },
            Self::Delete { key } => Operation::Delete { key: key.to_vec() },
        }
    }
}

impl<'a> From<&'a Operation> for WireOperation<'a> {
    fn from(operation: &'a Operation) -> Self {
        match operation {
            Operation::Get { key } => Self::Get { key },
            Operation::Put { key, value } => Self::Put { key, value },
            Operation::Delete { key } => Self::Delete { key },
        }
    }
}

/// A request submitted by a client.
///
/// Shard identities are not transmitted. The receiving node
/// derives them from operation keys using the routing algorithm.
#[derive(Debug, PartialEq, Eq, Encode, Decode)]
pub enum Request<'a> {
    Single(WireOperation<'a>),
    Batch(#[kata(max_len = 1024)] Vec<WireOperation<'a>>),
}

/// An operation failure reported by a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Encode, Decode)]
pub enum WireError {
    UnknownShard,
    Unavailable,
}

impl From<WorkerError> for WireError {
    fn from(error: WorkerError) -> Self {
        match error {
            WorkerError::UnknownShard => Self::UnknownShard,
            WorkerError::Disconnected => Self::Unavailable,
        }
    }
}

/// The result of an individual operation.
///
/// Missing values and empty values are represented separately.
#[derive(Debug, PartialEq, Eq, Encode, Decode)]
pub enum WireResponse<'a> {
    Value {
        #[kata(max_len = 65535)]
        value: &'a [u8],
    },
    Missing,
    Stored,
    Deleted(bool),
    Error(WireError),
}

impl<'a> From<&'a Response> for WireResponse<'a> {
    fn from(response: &'a Response) -> Self {
        match response {
            Response::Value(Some(value)) => Self::Value { value },
            Response::Value(None) => Self::Missing,
            Response::Stored => Self::Stored,
            Response::Deleted(deleted) => Self::Deleted(*deleted),
        }
    }
}

impl WireResponse<'_> {
    /// Converts a borrowed wire response into an owned result.
    pub fn into_owned(self) -> Result<Response, WireError> {
        match self {
            Self::Value { value } => Ok(Response::Value(Some(value.to_vec()))),
            Self::Missing => Ok(Response::Value(None)),
            Self::Stored => Ok(Response::Stored),
            Self::Deleted(deleted) => Ok(Response::Deleted(deleted)),
            Self::Error(error) => Err(error),
        }
    }
}

/// A reply returned to a client.
///
/// Batch responses preserve the order of the original request.
#[derive(Debug, PartialEq, Eq, Encode, Decode)]
pub enum Reply<'a> {
    Single(WireResponse<'a>),
    Batch(#[kata(max_len = 1024)] Vec<WireResponse<'a>>),
}

#[cfg(test)]
mod tests {
    use super::*;
    use kata::decode;

    #[test]
    fn encodes_and_decodes_single_request() {
        let request = Request::Single(WireOperation::Put {
            key: b"key",
            value: b"value",
        });

        let mut buffer = [0; 128];
        let len = request.encode_into(&mut buffer).unwrap();

        let decoded: Request<'_> = decode(&buffer[..len]).unwrap();

        assert_eq!(decoded, request);
    }

    #[test]
    fn encodes_and_decodes_batch_request() {
        let request = Request::Batch(vec![
            WireOperation::Put {
                key: b"key",
                value: b"value",
            },
            WireOperation::Get { key: b"key" },
            WireOperation::Delete { key: b"key" },
        ]);

        let mut buffer = [0; 128];
        let len = request.encode_into(&mut buffer).unwrap();

        let decoded: Request<'_> = decode(&buffer[..len]).unwrap();

        assert_eq!(decoded, request);
    }

    #[test]
    fn encodes_and_decodes_batch_reply() {
        let reply = Reply::Batch(vec![
            WireResponse::Stored,
            WireResponse::Value { value: b"value" },
            WireResponse::Deleted(true),
            WireResponse::Missing,
            WireResponse::Error(WireError::UnknownShard),
        ]);

        let mut buffer = [0; 128];
        let len = reply.encode_into(&mut buffer).unwrap();

        let decoded: Reply<'_> = decode(&buffer[..len]).unwrap();

        assert_eq!(decoded, reply);
    }

    #[test]
    fn distinguishes_empty_and_missing_values() {
        let reply = Reply::Batch(vec![
            WireResponse::Value { value: b"" },
            WireResponse::Missing,
        ]);

        let mut buffer = [0; 128];
        let len = reply.encode_into(&mut buffer).unwrap();

        let decoded: Reply<'_> = decode(&buffer[..len]).unwrap();

        assert_eq!(decoded, reply);
    }

    #[test]
    fn rejects_oversized_keys() {
        let key = vec![0; MAX_KEY_LEN + 1];

        let request = Request::Single(WireOperation::Get { key: &key });

        let mut buffer = [0; 1024];

        assert!(request.encode_into(&mut buffer).is_err());
    }

    #[test]
    fn rejects_oversized_values() {
        let value = vec![0; MAX_VALUE_LEN + 1];

        let request = Request::Single(WireOperation::Put {
            key: b"key",
            value: &value,
        });

        let mut buffer = vec![0; MAX_VALUE_LEN + 1024];

        assert!(request.encode_into(&mut buffer).is_err());
    }

    #[test]
    fn rejects_oversized_batches() {
        let operations = (0..MAX_BATCH_LEN + 1)
            .map(|_| WireOperation::Get { key: b"key" })
            .collect();

        let request = Request::Batch(operations);
        let mut buffer = vec![0; 16384];

        assert!(request.encode_into(&mut buffer).is_err());
    }

    #[test]
    fn converts_between_wire_and_owned_operations() {
        let operation = Operation::Put {
            key: b"key".to_vec(),
            value: b"value".to_vec(),
        };

        let wire = WireOperation::from(&operation);

        assert_eq!(wire.key(), b"key");

        match wire.into_owned() {
            Operation::Put { key, value } => {
                assert_eq!(key, b"key");
                assert_eq!(value, b"value");
            }
            _ => panic!("expected put operation"),
        }
    }

    #[test]
    fn converts_between_wire_and_owned_responses() {
        let response = Response::Value(Some(b"value".to_vec()));
        let wire = WireResponse::from(&response);

        assert_eq!(wire.into_owned(), Ok(response));
    }
}
