//! Client-side serialization of typed values.

use kata::{Decode, Encode, decode};

use crate::protocol::MAX_VALUE_LEN;
use crate::{Client, ClientError, Response};

const INITIAL_VALUE_SIZE: usize = 256;

/// Encodes a value within the protocol's maximum value size.
///
/// The buffer grows only when the codec reports insufficient
/// capacity.
pub(crate) fn encode_value<T: Encode>(value: &T) -> Result<Vec<u8>, ClientError> {
    let mut buffer = vec![0; INITIAL_VALUE_SIZE];

    loop {
        match value.encode_into(&mut buffer) {
            Ok(length) => {
                buffer.truncate(length);

                return Ok(buffer);
            }
            Err(kata::Error::BufferTooSmall) if buffer.len() < MAX_VALUE_LEN => {
                let length = (buffer.len() * 2).min(MAX_VALUE_LEN);

                buffer.resize(length, 0);
            }
            Err(error) => return Err(error.into()),
        }
    }
}

impl Client {
    /// Encodes and stores a value using Kata.
    ///
    /// The encoded representation must fit within the protocol's
    /// maximum value size.
    pub fn put_encoded<T: Encode>(
        &mut self,
        key: impl AsRef<[u8]>,
        value: &T,
    ) -> Result<(), ClientError> {
        let value = encode_value(value)?;

        self.put(key, value)
    }

    /// Retrieves and decodes a value using Kata.
    ///
    /// Returns `None` if the key does not exist. The decoded value
    /// must own its data because the underlying byte buffer is
    /// released before this method returns.
    pub fn get_decoded<T>(&mut self, key: impl AsRef<[u8]>) -> Result<Option<T>, ClientError>
    where
        T: for<'a> Decode<'a>,
    {
        self.get(key)?
            .map(|value| decode(&value).map_err(ClientError::from))
            .transpose()
    }
}

impl Response {
    /// Decodes the value returned by a get operation.
    ///
    /// Unlike `Client::get_decoded`, the decoded value may borrow
    /// from the response because its underlying buffer remains alive.
    pub fn decode_value<'a, T>(&'a self) -> Result<Option<T>, ClientError>
    where
        T: Decode<'a>,
    {
        match self {
            Self::Value(Some(value)) => Ok(Some(decode(value)?)),
            Self::Value(None) => Ok(None),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    use crate::{Batch, Server};

    #[derive(Debug, PartialEq, Eq, Encode, Decode)]
    struct User {
        id: u64,
        name: String,
    }

    #[test]
    fn encodes_and_decodes_values() {
        let user = User {
            id: 42,
            name: "Alice".into(),
        };

        let encoded = encode_value(&user).unwrap();
        let decoded: User = decode(&encoded).unwrap();

        assert_eq!(decoded, user);
    }

    #[test]
    fn grows_encoding_buffer() {
        let value = "a".repeat(8192);

        let encoded = encode_value(&value).unwrap();
        let decoded: String = decode(&encoded).unwrap();

        assert_eq!(decoded, value);
    }

    #[test]
    fn rejects_oversized_values() {
        let value = "a".repeat(MAX_VALUE_LEN + 1);

        assert!(matches!(
            encode_value(&value),
            Err(ClientError::Codec(kata::Error::BufferTooSmall))
        ));
    }

    #[test]
    fn decodes_response_values() {
        let response = Response::Value(Some(encode_value(&42_u64).unwrap()));

        assert_eq!(response.decode_value::<u64>().unwrap(), Some(42));
    }

    #[test]
    fn decodes_missing_values() {
        let response = Response::Value(None);

        assert_eq!(response.decode_value::<u64>().unwrap(), None);
    }

    #[test]
    fn rejects_non_value_responses() {
        assert!(matches!(
            Response::Stored.decode_value::<u64>(),
            Err(ClientError::UnexpectedResponse)
        ));
    }

    #[test]
    fn rejects_invalid_encoded_values() {
        let response = Response::Value(Some(vec![0]));

        assert!(matches!(
            response.decode_value::<u64>(),
            Err(ClientError::Codec(kata::Error::UnexpectedEof))
        ));
    }

    #[test]
    fn stores_and_retrieves_typed_values() {
        let server = Server::builder()
            .address("127.0.0.1:0")
            .shards(4)
            .workers(1)
            .build()
            .unwrap();

        let address = server.local_addr().unwrap();

        thread::spawn(move || {
            server.run().unwrap();
        });

        let mut client = Client::connect(address).unwrap();

        let user = User {
            id: 42,
            name: "Alice".into(),
        };

        client.put_encoded("user:42", &user).unwrap();

        assert_eq!(client.get_decoded::<User>("user:42").unwrap(), Some(user));

        assert_eq!(client.get_decoded::<User>("missing").unwrap(), None);
    }

    #[test]
    fn executes_typed_batches() {
        let server = Server::builder()
            .address("127.0.0.1:0")
            .shards(4)
            .workers(1)
            .build()
            .unwrap();

        let address = server.local_addr().unwrap();

        thread::spawn(move || {
            server.run().unwrap();
        });

        let mut client = Client::connect(address).unwrap();

        let user = User {
            id: 42,
            name: "Alice".into(),
        };

        let batch = Batch::new()
            .put_encoded("user:42", &user)
            .unwrap()
            .get("user:42");

        let responses: Vec<_> = client
            .execute_batch(batch)
            .into_iter()
            .map(Result::unwrap)
            .collect();

        assert_eq!(responses[0], Response::Stored);
        assert_eq!(responses[1].decode_value::<User>().unwrap(), Some(user));
    }
}
