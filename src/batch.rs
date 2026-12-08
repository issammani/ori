//! Distributed batch partitioning and execution.

use std::collections::HashMap;
use std::sync::Arc;
use std::thread;

use crate::protocol::{MAX_BATCH_LEN, WireOperation};
use crate::{Client, ClientError, ClusterConfig, NodeId, Operation, Response};

type IndexedOperation<'a> = (usize, WireOperation<'a>);
type BatchResponses = Vec<Result<Response, ClientError>>;

/// Partitions operations by their destination node.
fn partition<'a>(
    cluster: &ClusterConfig,
    operations: &'a [Operation],
) -> HashMap<NodeId, Vec<IndexedOperation<'a>>> {
    let mut groups = HashMap::new();

    for (index, operation) in operations.iter().enumerate() {
        let operation = WireOperation::from(operation);
        let node = cluster.route(operation.key());

        groups
            .entry(node.id)
            .or_insert_with(Vec::new)
            .push((index, operation));
    }

    groups
}

/// Executes a distributed batch and restores response order.
///
/// Each destination receives its operations in submission
/// order. Independent destinations execute concurrently.
pub(crate) fn execute(
    cluster: &ClusterConfig,
    connections: &mut HashMap<NodeId, Client>,
    operations: &[Operation],
) -> BatchResponses {
    let mut groups = partition(cluster, operations);

    let mut responses: BatchResponses = (0..operations.len())
        .map(|_| Err(ClientError::Disconnected))
        .collect();

    for &id in groups.keys() {
        let node = cluster.node(id).unwrap();

        if let Err(error) = crate::cluster_client::connection(connections, *node) {
            let error = Arc::new(error);

            for (index, _) in &groups[&id] {
                responses[*index] = Err(ClientError::Batch(Arc::clone(&error)));
            }
        }
    }

    if groups.len() == 1 {
        let (id, group) = groups.into_iter().next().unwrap();

        if let Some(client) = connections.get_mut(&id) {
            let (indices, operations): (Vec<_>, Vec<_>) = group.into_iter().unzip();

            restore(&mut responses, indices, execute_group(client, operations));
        }

        return responses;
    }

    thread::scope(|scope| {
        let mut pending = Vec::with_capacity(groups.len());

        for (&id, client) in connections {
            let Some(group) = groups.remove(&id) else {
                continue;
            };

            let (indices, operations): (Vec<_>, Vec<_>) = group.into_iter().unzip();

            let handle = scope.spawn(move || execute_group(client, operations));

            pending.push((indices, handle));
        }

        for (indices, handle) in pending {
            if let Ok(results) = handle.join() {
                restore(&mut responses, indices, results);
            }
        }
    });

    responses
}

/// Executes a node-local group in bounded wire batches.
///
/// Operations remain borrowed from the original caller.
/// Requests to the same node are issued sequentially.
fn execute_group(client: &mut Client, operations: Vec<WireOperation<'_>>) -> BatchResponses {
    let mut responses = Vec::with_capacity(operations.len());
    let mut operations = operations.into_iter();

    loop {
        let batch: Vec<_> = operations.by_ref().take(MAX_BATCH_LEN).collect();

        if batch.is_empty() {
            break;
        }

        let count = batch.len();

        match client.execute_wire_batch(batch) {
            Ok(results) => {
                responses.extend(
                    results
                        .into_iter()
                        .map(|result| result.map_err(ClientError::from)),
                );
            }
            Err(error) => {
                let error = Arc::new(error);

                responses.extend((0..count).map(|_| Err(ClientError::Batch(Arc::clone(&error)))));

                // Earlier mutations may have executed even
                // when no response was received.
                responses.extend(operations.map(|_| Err(ClientError::Disconnected)));

                break;
            }
        }
    }

    responses
}

/// Restores node-local results to their original batch positions.
fn restore(
    responses: &mut [Result<Response, ClientError>],
    indices: Vec<usize>,
    results: BatchResponses,
) {
    for (index, result) in indices.into_iter().zip(results) {
        responses[index] = result;
    }
}
