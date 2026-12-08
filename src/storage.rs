use std::collections::HashMap;

/// An in-memory store mapping binary keys to binary values.
///
/// Storage is exclusively owned by its caller and provides no
/// internal synchronization. Concurrent execution is handled
/// independently at the shard level.
#[derive(Default)]
pub struct Storage {
    entries: HashMap<Vec<u8>, Vec<u8>>,
}

impl Storage {
    /// Creates an empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a store with capacity for at least the specified
    /// number of entries without reallocating the hash table.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            entries: HashMap::with_capacity(capacity),
        }
    }

    /// Returns the value associated with a key.
    ///
    /// Both the lookup key and the returned value are borrowed,
    /// avoiding allocations and copies during reads.
    pub fn get(&self, key: impl AsRef<[u8]>) -> Option<&[u8]> {
        self.entries.get(key.as_ref()).map(Vec::as_slice)
    }

    /// Inserts a key-value pair, returning the previous value
    /// if the key already exists.
    ///
    /// Owned keys and values transfer their allocations to the
    /// store. Borrowed inputs are copied into owned buffers.
    pub fn put(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Option<Vec<u8>> {
        self.entries.insert(key.into(), value.into())
    }

    /// Removes an entry and transfers ownership of its value
    /// back to the caller.
    pub fn delete(&mut self, key: impl AsRef<[u8]>) -> Option<Vec<u8>> {
        self.entries.remove(key.as_ref())
    }

    /// Returns the number of stored entries.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns whether the store is empty.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn creates_empty_storage() {
        let storage = Storage::new();

        assert!(storage.is_empty());
        assert_eq!(storage.len(), 0);
    }

    #[test]
    fn inserts_and_retrieves_value() {
        let mut storage = Storage::new();

        assert_eq!(storage.put(b"key".to_vec(), b"value".to_vec()), None);
        assert_eq!(storage.get(b"key"), Some(b"value".as_slice()));
        assert_eq!(storage.len(), 1);
    }

    #[test]
    fn replaces_existing_value() {
        let mut storage = Storage::new();

        storage.put(b"key".to_vec(), b"old".to_vec());

        let previous = storage.put(b"key".to_vec(), b"new".to_vec());

        assert_eq!(previous, Some(b"old".to_vec()));
        assert_eq!(storage.get(b"key"), Some(b"new".as_slice()));
        assert_eq!(storage.len(), 1);
    }

    #[test]
    fn deletes_existing_value() {
        let mut storage = Storage::new();

        storage.put(b"key".to_vec(), b"value".to_vec());

        assert_eq!(storage.delete(b"key"), Some(b"value".to_vec()));
        assert_eq!(storage.get(b"key"), None);
        assert!(storage.is_empty());
    }

    #[test]
    fn handles_missing_keys() {
        let mut storage = Storage::new();

        assert_eq!(storage.get(b"missing"), None);
        assert_eq!(storage.delete(b"missing"), None);
    }

    #[test]
    fn supports_binary_keys_and_values() {
        let mut storage = Storage::new();

        storage.put(vec![0x00, 0xFF], vec![0xFF, 0x00]);

        assert_eq!(storage.get([0x00, 0xFF]), Some([0xFF, 0x00].as_slice()));
    }

    #[test]
    fn accepts_string_keys_and_values() {
        let mut storage = Storage::new();

        storage.put("hello", "world");

        assert_eq!(storage.get("hello"), Some(b"world".as_slice()));
        assert_eq!(storage.delete("hello"), Some(b"world".to_vec()));
    }

    #[test]
    fn accepts_mixed_input_types() {
        let mut storage = Storage::new();

        storage.put("binary", [0x00, 0xFF]);
        storage.put(String::from("text"), b"value".as_slice());

        assert_eq!(storage.get(b"binary"), Some([0x00, 0xFF].as_slice()));
        assert_eq!(storage.get("text"), Some(b"value".as_slice()));
    }

    #[test]
    fn reuses_owned_value_allocation() {
        let mut storage = Storage::new();

        let value = vec![1, 2, 3];
        let pointer = value.as_ptr();

        storage.put("key", value);

        assert_eq!(storage.get("key").unwrap().as_ptr(), pointer);
    }
}
