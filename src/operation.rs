use crate::ShardId;

/// An operation submitted to a storage worker.
///
/// Operations own their data so they can be transferred
/// between threads without borrowing from the caller.
pub enum Operation {
    Get { key: Vec<u8> },
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

impl Operation {
    /// Creates an operation that retrieves a value.
    pub fn get(key: impl Into<Vec<u8>>) -> Self {
        Self::Get { key: key.into() }
    }

    /// Creates an operation that inserts or replaces a value.
    pub fn put(key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Self {
        Self::Put {
            key: key.into(),
            value: value.into(),
        }
    }

    /// Creates an operation that removes a key.
    pub fn delete(key: impl Into<Vec<u8>>) -> Self {
        Self::Delete { key: key.into() }
    }
}

/// The result of executing a storage operation.
#[derive(Debug, PartialEq, Eq)]
pub enum Response {
    Value(Option<Vec<u8>>),
    Stored,
    Deleted(bool),
}

/// An operation associated with its destination shard.
pub struct RoutedOperation {
    pub shard: ShardId,
    pub operation: Operation,
}
