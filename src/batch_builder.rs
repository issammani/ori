//! Construction of batches of storage operations.

use kata::Encode;

use crate::typed::encode_value;
use crate::{ClientError, Operation};

/// An ordered collection of storage operations.
///
/// A batch owns its keys and values and can be reused across
/// requests. Operations are submitted in insertion order.
///
/// Batches do not provide transactional guarantees.
#[derive(Default)]
pub struct Batch {
    operations: Vec<Operation>,
}

impl Batch {
    /// Creates an empty batch.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a batch with capacity for at least the specified
    /// number of operations.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            operations: Vec::with_capacity(capacity),
        }
    }

    /// Appends a get operation.
    pub fn get(mut self, key: impl Into<Vec<u8>>) -> Self {
        self.push(Operation::get(key));

        self
    }

    /// Appends a put operation.
    pub fn put(mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Self {
        self.push(Operation::put(key, value));

        self
    }

    /// Encodes a value using Kata and appends a put operation.
    ///
    /// Encoding takes place during batch construction, before
    /// any operations are submitted to a server.
    pub fn put_encoded<T: Encode>(
        self,
        key: impl Into<Vec<u8>>,
        value: &T,
    ) -> Result<Self, ClientError> {
        let value = encode_value(value)?;

        Ok(self.put(key, value))
    }

    /// Appends a delete operation.
    pub fn delete(mut self, key: impl Into<Vec<u8>>) -> Self {
        self.push(Operation::delete(key));

        self
    }

    /// Appends an existing operation.
    pub fn push(&mut self, operation: Operation) {
        self.operations.push(operation);
    }

    /// Returns the operations in insertion order.
    pub fn operations(&self) -> &[Operation] {
        &self.operations
    }

    /// Transfers ownership of the operations to the caller.
    pub fn into_operations(self) -> Vec<Operation> {
        self.operations
    }

    /// Returns the number of operations in the batch.
    pub fn len(&self) -> usize {
        self.operations.len()
    }

    /// Returns whether the batch contains no operations.
    pub fn is_empty(&self) -> bool {
        self.operations.is_empty()
    }

    /// Removes all operations while retaining the allocated capacity.
    pub fn clear(&mut self) {
        self.operations.clear();
    }
}

impl AsRef<[Operation]> for Batch {
    fn as_ref(&self) -> &[Operation] {
        self.operations()
    }
}

impl From<Vec<Operation>> for Batch {
    fn from(operations: Vec<Operation>) -> Self {
        Self { operations }
    }
}

impl FromIterator<Operation> for Batch {
    fn from_iter<T: IntoIterator<Item = Operation>>(iter: T) -> Self {
        Self {
            operations: iter.into_iter().collect(),
        }
    }
}

impl Extend<Operation> for Batch {
    fn extend<T: IntoIterator<Item = Operation>>(&mut self, iter: T) {
        self.operations.extend(iter);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn creates_empty_batch() {
        let batch = Batch::new();

        assert!(batch.is_empty());
        assert_eq!(batch.len(), 0);
    }

    #[test]
    fn preserves_operation_order() {
        let batch = Batch::new()
            .put("hello", "world")
            .get("hello")
            .delete("hello");

        assert_eq!(batch.len(), 3);

        assert!(matches!(
            &batch.operations()[0],
            Operation::Put { key, value }
                if key == b"hello" && value == b"world"
        ));

        assert!(matches!(
            &batch.operations()[1],
            Operation::Get { key } if key == b"hello"
        ));

        assert!(matches!(
            &batch.operations()[2],
            Operation::Delete { key } if key == b"hello"
        ));
    }

    #[test]
    fn supports_incremental_construction() {
        let mut batch = Batch::with_capacity(2);

        batch.push(Operation::get("first"));
        batch.push(Operation::get("second"));

        assert_eq!(batch.len(), 2);

        batch.clear();

        assert!(batch.is_empty());
    }

    #[test]
    fn collects_operations_from_iterator() {
        let batch: Batch = ["first", "second", "third"]
            .into_iter()
            .map(Operation::get)
            .collect();

        assert_eq!(batch.len(), 3);
    }

    #[test]
    fn reuses_owned_operations() {
        let operations = vec![Operation::get("hello")];
        let pointer = operations.as_ptr();

        let batch = Batch::from(operations);

        assert_eq!(batch.operations().as_ptr(), pointer);

        let operations = batch.into_operations();

        assert_eq!(operations.as_ptr(), pointer);
    }

    #[test]
    fn appends_encoded_values() {
        let batch = Batch::new().put_encoded("counter", &42_u64).unwrap();

        let Operation::Put { key, value } = &batch.operations()[0] else {
            panic!("expected put operation");
        };

        assert_eq!(key, b"counter");
        assert_eq!(kata::decode::<u64>(value).unwrap(), 42);
    }
}
