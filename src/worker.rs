use std::collections::HashMap;
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::thread::{self, JoinHandle};

use crate::{Operation, Response, RoutedOperation, Shard, ShardId};

/// An error encountered when communicating with a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerError {
    UnknownShard,
    Disconnected,
}

type BatchResponses = Vec<Result<Response, WorkerError>>;

/// A pending batch submitted to a worker.
pub(crate) struct PendingBatch {
    receiver: Receiver<BatchResponses>,
}

impl PendingBatch {
    /// Waits for the worker to finish executing the batch.
    pub(crate) fn wait(self) -> Result<BatchResponses, WorkerError> {
        self.receiver.recv().map_err(|_| WorkerError::Disconnected)
    }
}

/// A message carrying operations and their response channel.
enum Request {
    Single {
        shard: ShardId,
        operation: Operation,
        reply: SyncSender<Result<Response, WorkerError>>,
    },
    Batch {
        operations: Vec<RoutedOperation>,
        reply: SyncSender<BatchResponses>,
    },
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
            .send(Request::Single {
                shard,
                operation,
                reply,
            })
            .map_err(|_| WorkerError::Disconnected)?;

        receiver.recv().map_err(|_| WorkerError::Disconnected)?
    }

    /// Submits a batch of operations in a single request.
    ///
    /// Operations execute in submission order, and responses
    /// retain that order. Individual failures do not interrupt
    /// the remaining operations in the batch.
    pub fn execute_batch(
        &self,
        operations: Vec<RoutedOperation>,
    ) -> Result<Vec<Result<Response, WorkerError>>, WorkerError> {
        self.submit_batch(operations)?.wait()
    }

    /// Submits a batch without waiting for its execution.
    ///
    /// Submission may block when the worker's request queue
    /// is full, preserving backpressure.
    pub(crate) fn submit_batch(
        &self,
        operations: Vec<RoutedOperation>,
    ) -> Result<PendingBatch, WorkerError> {
        let (reply, receiver) = mpsc::sync_channel(1);

        let sender = self.sender.as_ref().ok_or(WorkerError::Disconnected)?;

        sender
            .send(Request::Batch { operations, reply })
            .map_err(|_| WorkerError::Disconnected)?;

        Ok(PendingBatch { receiver })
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
        match request {
            Request::Single {
                shard,
                operation,
                reply,
            } => {
                let response = execute_routed(&mut shards, shard, operation);

                let _ = reply.send(response);
            }
            Request::Batch { operations, reply } => {
                let responses = operations
                    .into_iter()
                    .map(|request| execute_routed(&mut shards, request.shard, request.operation))
                    .collect();

                let _ = reply.send(responses);
            }
        }
    }
}

/// Resolves an operation's destination within the worker.
fn execute_routed(
    shards: &mut HashMap<ShardId, Shard>,
    shard: ShardId,
    operation: Operation,
) -> Result<Response, WorkerError> {
    match shards.get_mut(&shard) {
        Some(shard) => Ok(execute(shard, operation)),
        None => Err(WorkerError::UnknownShard),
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

        assert_eq!(
            worker.execute(
                0,
                Operation::Put {
                    key: b"key".to_vec(),
                    value: b"value".to_vec(),
                },
            ),
            Ok(Response::Stored)
        );

        assert_eq!(
            worker.execute(
                0,
                Operation::Get {
                    key: b"key".to_vec(),
                },
            ),
            Ok(Response::Value(Some(b"value".to_vec())))
        );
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

        assert_eq!(
            worker.execute(
                0,
                Operation::Delete {
                    key: b"key".to_vec(),
                },
            ),
            Ok(Response::Deleted(true))
        );

        assert_eq!(
            worker.execute(
                0,
                Operation::Get {
                    key: b"key".to_vec(),
                },
            ),
            Ok(Response::Value(None))
        );
    }

    #[test]
    fn rejects_unknown_shard() {
        let worker = Worker::spawn(vec![Shard::new(0)], 16);

        assert_eq!(
            worker.execute(
                1,
                Operation::Get {
                    key: b"key".to_vec(),
                },
            ),
            Err(WorkerError::UnknownShard)
        );
    }

    #[test]
    fn owns_multiple_shards() {
        let worker = Worker::spawn(vec![Shard::new(0), Shard::new(1)], 16);

        for shard in 0..2 {
            worker
                .execute(
                    shard,
                    Operation::Put {
                        key: b"key".to_vec(),
                        value: vec![shard as u8],
                    },
                )
                .unwrap();
        }

        for shard in 0..2 {
            assert_eq!(
                worker.execute(
                    shard,
                    Operation::Get {
                        key: b"key".to_vec(),
                    },
                ),
                Ok(Response::Value(Some(vec![shard as u8])))
            );
        }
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
                        key: b"key".to_vec(),
                        value: b"first".to_vec(),
                    },
                )
            });

            let second = scope.spawn(|| {
                second.execute(
                    1,
                    Operation::Put {
                        key: b"key".to_vec(),
                        value: b"second".to_vec(),
                    },
                )
            });

            assert_eq!(first.join().unwrap(), Ok(Response::Stored));
            assert_eq!(second.join().unwrap(), Ok(Response::Stored));
        });
    }

    #[test]
    fn executes_batch_in_order() {
        let worker = Worker::spawn(vec![Shard::new(0)], 16);

        let responses = worker
            .execute_batch(vec![
                RoutedOperation {
                    shard: 0,
                    operation: Operation::Put {
                        key: b"key".to_vec(),
                        value: b"value".to_vec(),
                    },
                },
                RoutedOperation {
                    shard: 0,
                    operation: Operation::Get {
                        key: b"key".to_vec(),
                    },
                },
                RoutedOperation {
                    shard: 0,
                    operation: Operation::Delete {
                        key: b"key".to_vec(),
                    },
                },
                RoutedOperation {
                    shard: 0,
                    operation: Operation::Get {
                        key: b"key".to_vec(),
                    },
                },
            ])
            .unwrap();

        assert_eq!(
            responses,
            vec![
                Ok(Response::Stored),
                Ok(Response::Value(Some(b"value".to_vec()))),
                Ok(Response::Deleted(true)),
                Ok(Response::Value(None)),
            ]
        );
    }

    #[test]
    fn executes_batch_across_shards() {
        let worker = Worker::spawn(vec![Shard::new(0), Shard::new(1)], 16);

        let responses = worker
            .execute_batch(vec![
                RoutedOperation {
                    shard: 0,
                    operation: Operation::Put {
                        key: b"key".to_vec(),
                        value: b"first".to_vec(),
                    },
                },
                RoutedOperation {
                    shard: 1,
                    operation: Operation::Put {
                        key: b"key".to_vec(),
                        value: b"second".to_vec(),
                    },
                },
                RoutedOperation {
                    shard: 0,
                    operation: Operation::Get {
                        key: b"key".to_vec(),
                    },
                },
                RoutedOperation {
                    shard: 1,
                    operation: Operation::Get {
                        key: b"key".to_vec(),
                    },
                },
            ])
            .unwrap();

        assert_eq!(
            responses,
            vec![
                Ok(Response::Stored),
                Ok(Response::Stored),
                Ok(Response::Value(Some(b"first".to_vec()))),
                Ok(Response::Value(Some(b"second".to_vec()))),
            ]
        );
    }

    #[test]
    fn continues_batch_after_failure() {
        let worker = Worker::spawn(vec![Shard::new(0)], 16);

        let responses = worker
            .execute_batch(vec![
                RoutedOperation {
                    shard: 1,
                    operation: Operation::Get {
                        key: b"key".to_vec(),
                    },
                },
                RoutedOperation {
                    shard: 0,
                    operation: Operation::Put {
                        key: b"key".to_vec(),
                        value: b"value".to_vec(),
                    },
                },
            ])
            .unwrap();

        assert_eq!(
            responses,
            vec![Err(WorkerError::UnknownShard), Ok(Response::Stored),]
        );
    }

    #[test]
    fn accepts_empty_batch() {
        let worker = Worker::spawn(vec![Shard::new(0)], 16);

        assert!(worker.execute_batch(Vec::new()).unwrap().is_empty());
    }

    #[test]
    fn submits_batches_before_waiting() {
        let first = Worker::spawn(vec![Shard::new(0)], 16);
        let second = Worker::spawn(vec![Shard::new(1)], 16);

        let first = first
            .submit_batch(vec![RoutedOperation {
                shard: 0,
                operation: Operation::Put {
                    key: b"key".to_vec(),
                    value: b"first".to_vec(),
                },
            }])
            .unwrap();

        let second = second
            .submit_batch(vec![RoutedOperation {
                shard: 1,
                operation: Operation::Put {
                    key: b"key".to_vec(),
                    value: b"second".to_vec(),
                },
            }])
            .unwrap();

        assert_eq!(first.wait().unwrap(), vec![Ok(Response::Stored)]);
        assert_eq!(second.wait().unwrap(), vec![Ok(Response::Stored)]);
    }
}
