const OFFSET_BASIS: u64 = 0xcbf29ce484222325;
const PRIME: u64 = 0x100000001b3;

/// Computes a deterministic 64-bit FNV-1a hash.
///
/// Unlike the storage engine's internal hasher, this hash must
/// remain consistent across clients, nodes and process restarts
/// to preserve shard ownership.
pub fn hash(key: &[u8]) -> u64 {
    let mut hash = OFFSET_BASIS;

    for &byte in key {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(PRIME);
    }

    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashes_empty_key() {
        assert_eq!(hash(b""), 0xcbf29ce484222325);
    }

    #[test]
    fn matches_known_vectors() {
        assert_eq!(hash(b"a"), 0xaf63dc4c8601ec8c);
        assert_eq!(hash(b"foobar"), 0x85944171f73967e8);
        assert_eq!(hash(b"hello"), 0xa430d84680aabd0b);
    }

    #[test]
    fn hashes_binary_keys() {
        assert_eq!(hash(&[0x00]), 0xaf63bd4c8601b7df);
        assert_eq!(hash(&[0xFF]), 0xaf64724c8602eb6e);
    }

    #[test]
    fn preserves_byte_order() {
        assert_ne!(hash(b"abc"), hash(b"cba"));
    }
}
