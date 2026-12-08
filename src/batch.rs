//! Distributed batch partitioning and execution.

use std::collections::HashMap;
use std::sync::Arc;
use std::vec::IntoIter;

use crate::cluster_client::connection;
use crate::connection::Connection;
use crate::protocol::{MAX_BATCH_LEN, WireOperation};
use crate::{ClientBuilder, ClientError, ClusterConfig, NodeId, Operation, Response};

type IndexedOperation<'a> = (usize, WireOperation<'a>);
type BatchResponses = Vec<Result<Response, ClientError>>;

/// Operations awaiting execution on a destination node.
struct Group<'a> {
    operations: IntoIter<IndexedOperation<'a>>,
    pending: Vec<usize>,
}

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
/// Requests are submitted to all destination nodes before
/// their responses are collected. Each connection has at
/// most one outstanding request.
pub(crate) fn execute(
    cluster: &ClusterConfig,
    connections: &mut HashMap<NodeId, Connection>,
    operations: &[Operation],
    settings: ClientBuilder,
) -> BatchResponses {
    let mut responses: BatchResponses = (0..operations.len())
        .map(|_| Err(ClientError::NotExecuted))
        .collect();

    let mut groups = prepare(cluster, connections, operations, &mut responses, settings);

    while !groups.is_empty() {
        for (&id, group) in &mut groups {
            let connection = connections.get_mut(&id).unwrap();

            submit(connection, group, &mut responses);
        }

        for (&id, group) in &mut groups {
            let connection = connections.get_mut(&id).unwrap();

            collect(connection, group, &mut responses);
        }

        groups.retain(|_, group| group.operations.len() != 0);
    }

    responses
}

/// Establishes connections and prepares node-local operation groups.
fn prepare<'a>(
    cluster: &ClusterConfig,
    connections: &mut HashMap<NodeId, Connection>,
    operations: &'a [Operation],
    responses: &mut [Result<Response, ClientError>],
    settings: ClientBuilder,
) -> HashMap<NodeId, Group<'a>> {
    let mut groups = HashMap::new();

    for (id, operations) in partition(cluster, operations) {
        let node = *cluster.node(id).unwrap();

        match connection(connections, node, settings) {
            Ok(_) => {
                groups.insert(
                    id,
                    Group {
                        operations: operations.into_iter(),
                        pending: Vec::new(),
                    },
                );
            }
            Err(error) => {
                fail(
                    responses,
                    operations.into_iter().map(|(index, _)| index),
                    error,
                );
            }
        }
    }

    groups
}

/// Submits the next bounded batch to a destination node.
fn submit(
    connection: &mut Connection,
    group: &mut Group<'_>,
    responses: &mut [Result<Response, ClientError>],
) {
    let (indices, operations): (Vec<_>, Vec<_>) =
        group.operations.by_ref().take(MAX_BATCH_LEN).unzip();

    match connection.send_batch(operations) {
        Ok(()) => {
            group.pending = indices;
        }
        Err(error) => {
            fail(responses, indices, error);

            // Do not submit subsequent requests after a failure.
            group.operations.by_ref().for_each(drop);
        }
    }
}

/// Collects a pending reply and restores its original positions.
fn collect(
    connection: &mut Connection,
    group: &mut Group<'_>,
    responses: &mut [Result<Response, ClientError>],
) {
    if group.pending.is_empty() {
        return;
    }

    match connection.receive_batch(group.pending.len()) {
        Ok(results) => {
            for (index, result) in group.pending.drain(..).zip(results) {
                responses[index] = result.map_err(ClientError::from);
            }
        }
        Err(error) => {
            fail(responses, group.pending.drain(..), error);

            // Earlier mutations may have executed even when
            // no response was received.
            group.operations.by_ref().for_each(drop);
        }
    }
}

/// Assigns a shared failure to the affected operations.
fn fail(
    responses: &mut [Result<Response, ClientError>],
    indices: impl IntoIterator<Item = usize>,
    error: ClientError,
) {
    let error = Arc::new(error);

    for index in indices {
        responses[index] = Err(ClientError::Batch(Arc::clone(&error)));
    }
}
