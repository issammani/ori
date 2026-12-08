//! Local shard ownership and operation dispatch.

use std::collections::HashMap;
use std::num::NonZeroU32;

use crate::protocol::WireOperation;
use crate::{Response, RoutedOperation, Shard, ShardId, Worker, WorkerError, shard_for};

/// The local execution state shared by connection threads.
///
/// Workers own their assigned shards. Sharing this state
/// provides access to worker handles, not their storage.
pub(crate) struct Node {
    shard_count: NonZeroU32,
    assignments: HashMap<ShardId, usize>,
    workers: Vec<Worker>,
}

impl Node {
    /// Creates a standalone node owning every shard.
    pub(crate) fn new(
        shard_count: NonZeroU32,
        worker_count: NonZeroU32,
        queue_capacity: usize,
    ) -> Self {
        Self::with_shards(
            shard_count,
            (0..shard_count.get()).collect(),
            worker_count,
            queue_capacity,
        )
    }

    /// Distributes locally owned shards across independent workers.
    ///
    /// Worker assignments are based on local shard positions,
    /// rather than global shard identities, to avoid uneven
    /// distribution when ownership is sparse.
    pub(crate) fn with_shards(
        shard_count: NonZeroU32,
        shards: Vec<ShardId>,
        worker_count: NonZeroU32,
        queue_capacity: usize,
    ) -> Self {
        let worker_count = (worker_count.get() as usize).min(shards.len());

        let mut assignments = HashMap::with_capacity(shards.len());

        let mut groups: Vec<Vec<Shard>> = (0..worker_count).map(|_| Vec::new()).collect();

        for (index, id) in shards.into_iter().enumerate() {
            let worker = index % worker_count;

            assignments.insert(id, worker);
            groups[worker].push(Shard::new(id));
        }

        let workers = groups
            .into_iter()
            .map(|shards| Worker::spawn(shards, queue_capacity))
            .collect();

        Self {
            shard_count,
            assignments,
            workers,
        }
    }

    /// Resolves a key to its shard and local worker.
    ///
    /// Keys belonging to remote nodes are rejected rather
    /// than forwarded or stored locally.
    fn route(&self, key: &[u8]) -> Result<(ShardId, usize), WorkerError> {
        let shard = shard_for(key, self.shard_count);

        let worker = self
            .assignments
            .get(&shard)
            .copied()
            .ok_or(WorkerError::UnknownShard)?;

        Ok((shard, worker))
    }

    /// Executes an operation on the worker owning its shard.
    pub(crate) fn execute(&self, operation: WireOperation<'_>) -> Result<Response, WorkerError> {
        let (shard, worker) = self.route(operation.key())?;

        self.workers[worker].execute(shard, operation.into_owned())
    }

    /// Groups operations by worker and dispatches independent
    /// batches before collecting their responses.
    ///
    /// Operations assigned to the same worker retain their
    /// submission order. Responses are restored to the order
    /// of the original batch.
    pub(crate) fn execute_batch(
        &self,
        operations: Vec<WireOperation<'_>>,
    ) -> Vec<Result<Response, WorkerError>> {
        let count = operations.len();

        let mut groups: Vec<Vec<(usize, RoutedOperation)>> =
            (0..self.workers.len()).map(|_| Vec::new()).collect();

        let mut responses: Vec<Result<Response, WorkerError>> =
            (0..count).map(|_| Err(WorkerError::Disconnected)).collect();

        for (index, operation) in operations.into_iter().enumerate() {
            match self.route(operation.key()) {
                Ok((shard, worker)) => {
                    groups[worker].push((
                        index,
                        RoutedOperation {
                            shard,
                            operation: operation.into_owned(),
                        },
                    ));
                }
                Err(error) => {
                    responses[index] = Err(error);
                }
            }
        }

        let mut pending = Vec::with_capacity(self.workers.len());

        for (worker, group) in self.workers.iter().zip(groups) {
            if group.is_empty() {
                continue;
            }

            let (indices, operations): (Vec<_>, Vec<_>) = group.into_iter().unzip();

            if let Ok(batch) = worker.submit_batch(operations) {
                pending.push((indices, batch));
            }
        }

        for (indices, batch) in pending {
            if let Ok(results) = batch.wait() {
                for (index, result) in indices.into_iter().zip(results) {
                    responses[index] = result;
                }
            }
        }

        responses
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routes_operations_to_local_workers() {
        let node = Node::new(
            NonZeroU32::new(16).unwrap(),
            NonZeroU32::new(4).unwrap(),
            16,
        );

        assert_eq!(
            node.execute(WireOperation::Put {
                key: b"key",
                value: b"value",
            }),
            Ok(Response::Stored)
        );

        assert_eq!(
            node.execute(WireOperation::Get { key: b"key" }),
            Ok(Response::Value(Some(b"value".to_vec())))
        );

        assert_eq!(
            node.execute(WireOperation::Delete { key: b"key" }),
            Ok(Response::Deleted(true))
        );
    }

    #[test]
    fn preserves_batch_response_order() {
        let node = Node::new(
            NonZeroU32::new(16).unwrap(),
            NonZeroU32::new(4).unwrap(),
            16,
        );

        let responses = node.execute_batch(vec![
            WireOperation::Put {
                key: b"hello",
                value: b"first",
            },
            WireOperation::Put {
                key: b"foobar",
                value: b"second",
            },
            WireOperation::Get { key: b"foobar" },
            WireOperation::Get { key: b"hello" },
            WireOperation::Delete { key: b"foobar" },
            WireOperation::Get { key: b"foobar" },
        ]);

        assert_eq!(
            responses,
            vec![
                Ok(Response::Stored),
                Ok(Response::Stored),
                Ok(Response::Value(Some(b"second".to_vec()))),
                Ok(Response::Value(Some(b"first".to_vec()))),
                Ok(Response::Deleted(true)),
                Ok(Response::Value(None)),
            ]
        );
    }

    #[test]
    fn rejects_operations_for_remote_shards() {
        let node = Node::with_shards(NonZeroU32::new(16).unwrap(), vec![8], NonZeroU32::MIN, 16);

        assert_eq!(
            node.execute(WireOperation::Put {
                key: b"hello",
                value: b"value",
            }),
            Err(WorkerError::UnknownShard)
        );

        assert_eq!(
            node.execute(WireOperation::Put {
                key: b"foobar",
                value: b"value",
            }),
            Ok(Response::Stored)
        );
    }

    #[test]
    fn distributes_sparse_shards_across_workers() {
        let node = Node::with_shards(
            NonZeroU32::new(16).unwrap(),
            vec![0, 4, 8, 12],
            NonZeroU32::new(4).unwrap(),
            16,
        );

        assert_eq!(node.assignments[&0], 0);
        assert_eq!(node.assignments[&4], 1);
        assert_eq!(node.assignments[&8], 2);
        assert_eq!(node.assignments[&12], 3);
    }

    #[test]
    fn rejects_remote_operations_within_batch() {
        let node = Node::with_shards(NonZeroU32::new(16).unwrap(), vec![8], NonZeroU32::MIN, 16);

        let responses = node.execute_batch(vec![
            WireOperation::Get { key: b"hello" },
            WireOperation::Put {
                key: b"foobar",
                value: b"value",
            },
            WireOperation::Get { key: b"foobar" },
        ]);

        assert_eq!(
            responses,
            vec![
                Err(WorkerError::UnknownShard),
                Ok(Response::Stored),
                Ok(Response::Value(Some(b"value".to_vec()))),
            ]
        );
    }

    #[test]
    fn supports_nodes_without_assigned_shards() {
        let node = Node::with_shards(
            NonZeroU32::new(16).unwrap(),
            Vec::new(),
            NonZeroU32::MIN,
            16,
        );

        assert!(node.workers.is_empty());

        assert_eq!(
            node.execute(WireOperation::Get { key: b"hello" }),
            Err(WorkerError::UnknownShard)
        );
    }
}
