use std::num::NonZeroU32;

use crate::{Storage, hash};

/// Identifies a partition of the key space.
pub type ShardId = u32;

/// Determines the shard responsible for a key.
///
/// The shard count must remain consistent across clients and
/// nodes. Changing it changes the mapping of keys to shards.
pub fn shard_for(key: &[u8], count: NonZeroU32) -> ShardId {
    (hash(key) % u64::from(count.get())) as ShardId
}

/// An independently owned partition of the key space.
///
/// A shard owns its storage and has no knowledge of other
/// shards, workers or nodes.
pub struct Shard {
    id: ShardId,
    storage: Storage,
}

impl Shard {
    /// Creates an empty shard with the given identity.
    pub fn new(id: ShardId) -> Self {
        Self {
            id,
            storage: Storage::new(),
        }
    }

    /// Creates a shard with preallocated storage capacity.
    pub fn with_capacity(id: ShardId, capacity: usize) -> Self {
        Self {
            id,
            storage: Storage::with_capacity(capacity),
        }
    }

    /// Returns the shard's identity.
    pub fn id(&self) -> ShardId {
        self.id
    }

    /// Returns a borrowed reference to the shard's storage.
    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    /// Returns exclusive access to the shard's storage.
    pub fn storage_mut(&mut self) -> &mut Storage {
        &mut self.storage
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routes_keys_to_valid_shards() {
        let count = NonZeroU32::new(16).unwrap();

        for key in 0u64..1000 {
            assert!(shard_for(&key.to_be_bytes(), count) < count.get());
        }
    }

    #[test]
    fn routes_keys_deterministically() {
        let count = NonZeroU32::new(16).unwrap();

        assert_eq!(shard_for(b"hello", count), 11);
        assert_eq!(shard_for(b"foobar", count), 8);
    }

    #[test]
    fn routes_all_keys_to_single_shard() {
        let count = NonZeroU32::MIN;

        assert_eq!(shard_for(b"hello", count), 0);
        assert_eq!(shard_for(b"world", count), 0);
        assert_eq!(shard_for(b"", count), 0);
    }

    #[test]
    fn creates_shard_with_identity() {
        let shard = Shard::new(42);

        assert_eq!(shard.id(), 42);
        assert!(shard.storage().is_empty());
    }

    #[test]
    fn maintains_independent_storage() {
        let mut first = Shard::new(0);
        let mut second = Shard::new(1);

        first.storage_mut().put(b"key".to_vec(), b"first".to_vec());

        second
            .storage_mut()
            .put(b"key".to_vec(), b"second".to_vec());

        assert_eq!(first.storage().get(b"key"), Some(b"first".as_slice()));
        assert_eq!(second.storage().get(b"key"), Some(b"second".as_slice()));
    }
}
