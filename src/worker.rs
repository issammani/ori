use std::collections::HashMap;
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::thread::{self, JoinHandle};

use crate::{Operation, Response, Shard, ShardId};

/// An error encountered when communicating with a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerError {
    UnknownShard,
    Disconnected,
}

/// A message carrying an operation and its response channel.
struct Request {
    shard: ShardId,
    operation: Operation,
    reply: SyncSender<Result<Response, WorkerError>>,
}

/// A handle to an independently executing storage worker.
///
/// The worker exclusively owns its assigned shards. Requests
/// are transferred through a bounded channel, providing
/// backpressure when the worker cannot keep up.
pub struct Worker {
    sender: Option<SyncSender<Request>>,
    thread: Option<JoinHandle<()>>,
}

impl Worker {
    /// Starts a worker with the supplied shards and queue capacity.
    pub fn spawn(shards: Vec<Shard>, queue_capacity: usize) -> Self {
        let (sender, receiver) = mpsc::sync_channel(queue_capacity);

        let thread = thread::spawn(move || {
            run(shards, receiver);
        });

        Self {
            sender: Some(sender),
            thread: Some(thread),
        }
    }

    /// Submits an operation and waits for its response.
    pub fn execute(&self, shard: ShardId, operation: Operation) -> Result<Response, WorkerError> {
        let (reply, receiver) = mpsc::sync_channel(1);

        let sender = self.sender.as_ref().ok_or(WorkerError::Disconnected)?;

        sender
            .send(Request {
                shard,
                operation,
                reply,
            })
            .map_err(|_| WorkerError::Disconnected)?;

        receiver.recv().map_err(|_| WorkerError::Disconnected)?
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        // Disconnect the request channel before joining so the
        // worker can finish processing and exit its receive loop.
        drop(self.sender.take());

        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Processes requests sequentially against exclusively owned shards.
fn run(shards: Vec<Shard>, receiver: Receiver<Request>) {
    let mut shards: HashMap<ShardId, Shard> = shards
        .into_iter()
        .map(|shard| (shard.id(), shard))
        .collect();

    while let Ok(request) = receiver.recv() {
        let response = match shards.get_mut(&request.shard) {
            Some(shard) => Ok(execute(shard, request.operation)),
            None => Err(WorkerError::UnknownShard),
        };

        let _ = request.reply.send(response);
    }
}

/// Executes an operation against a local shard.
fn execute(shard: &mut Shard, operation: Operation) -> Response {
    let storage = shard.storage_mut();

    match operation {
        Operation::Get { key } => Response::Value(storage.get(&key).map(<[u8]>::to_vec)),
        Operation::Put { key, value } => {
            storage.put(key, value);

            Response::Stored
        }
        Operation::Delete { key } => Response::Deleted(storage.delete(&key).is_some()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stores_and_retrieves_value() {
        let worker = Worker::spawn(vec![Shard::new(0)], 16);

        let response = worker.execute(
            0,
            Operation::Put {
                key: b"key".to_vec(),
                value: b"value".to_vec(),
            },
        );

        assert_eq!(response, Ok(Response::Stored));

        let response = worker.execute(
            0,
            Operation::Get {
                key: b"key".to_vec(),
            },
        );

        assert_eq!(response, Ok(Response::Value(Some(b"value".to_vec()))));
    }

    #[test]
    fn deletes_value() {
        let worker = Worker::spawn(vec![Shard::new(0)], 16);

        worker
            .execute(
                0,
                Operation::Put {
                    key: b"key".to_vec(),
                    value: b"value".to_vec(),
                },
            )
            .unwrap();

        let response = worker.execute(
            0,
            Operation::Delete {
                key: b"key".to_vec(),
            },
        );

        assert_eq!(response, Ok(Response::Deleted(true)));

        let response = worker.execute(
            0,
            Operation::Get {
                key: b"key".to_vec(),
            },
        );

        assert_eq!(response, Ok(Response::Value(None)));
    }

    #[test]
    fn rejects_unknown_shard() {
        let worker = Worker::spawn(vec![Shard::new(0)], 16);

        let response = worker.execute(
            1,
            Operation::Get {
                key: b"key".to_vec(),
            },
        );

        assert_eq!(response, Err(WorkerError::UnknownShard));
    }

    #[test]
    fn owns_multiple_shards() {
        let worker = Worker::spawn(vec![Shard::new(0), Shard::new(1)], 16);

        worker
            .execute(
                0,
                Operation::Put {
                    key: b"key".to_vec(),
                    value: b"first".to_vec(),
                },
            )
            .unwrap();

        let response = worker.execute(
            1,
            Operation::Get {
                key: b"key".to_vec(),
            },
        );

        assert_eq!(response, Ok(Response::Value(None)));
    }

    #[test]
    fn executes_independent_workers() {
        let first = Worker::spawn(vec![Shard::new(0)], 16);
        let second = Worker::spawn(vec![Shard::new(1)], 16);

        thread::scope(|scope| {
            let first = scope.spawn(|| {
                first.execute(
                    0,
                    Operation::Put {
                        key: b"first".to_vec(),
                        value: b"value".to_vec(),
                    },
                )
            });

            let second = scope.spawn(|| {
                second.execute(
                    1,
                    Operation::Put {
                        key: b"second".to_vec(),
                        value: b"value".to_vec(),
                    },
                )
            });

            assert_eq!(first.join().unwrap(), Ok(Response::Stored));
            assert_eq!(second.join().unwrap(), Ok(Response::Stored));
        });
    }
}
