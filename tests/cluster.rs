use std::net::TcpListener;
use std::num::NonZeroU32;
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Duration;

use kata::{Encode, decode};

use ori::frame::{read_frame, write_frame};
use ori::protocol::{Reply, Request, WireOperation, WireResponse};
use ori::{ClientError, ClusterClient, ClusterConfig, NodeConfig, Operation, Response};

const TIMEOUT: Duration = Duration::from_secs(5);

#[test]
fn routes_requests_directly_to_owning_nodes() {
    let first = TcpListener::bind("127.0.0.1:0").unwrap();
    let second = TcpListener::bind("127.0.0.1:0").unwrap();

    let cluster = configuration(&first, &second);

    let first = thread::spawn(move || {
        serve_gets(first, b"foobar", b"first", 2);
    });

    let second = thread::spawn(move || {
        serve_gets(second, b"hello", b"second", 1);
    });

    let mut client = ClusterClient::new(cluster);

    assert_eq!(client.get(b"foobar").unwrap(), Some(b"first".to_vec()));

    assert_eq!(client.get(b"hello").unwrap(), Some(b"second".to_vec()));

    assert_eq!(client.get(b"foobar").unwrap(), Some(b"first".to_vec()));

    first.join().unwrap();
    second.join().unwrap();
}

#[test]
fn executes_distributed_batch_in_parallel() {
    let first = TcpListener::bind("127.0.0.1:0").unwrap();
    let second = TcpListener::bind("127.0.0.1:0").unwrap();

    let cluster = configuration(&first, &second);

    let (first_ready, first_wait) = mpsc::channel();
    let (second_ready, second_wait) = mpsc::channel();

    thread::scope(|scope| {
        scope.spawn(move || {
            serve_batch(first, b"foobar", b"first", first_ready, second_wait);
        });

        scope.spawn(move || {
            serve_batch(second, b"hello", b"second", second_ready, first_wait);
        });

        let mut client = ClusterClient::new(cluster);

        let operations = vec![
            Operation::Get {
                key: b"hello".to_vec(),
            },
            Operation::Get {
                key: b"foobar".to_vec(),
            },
            Operation::Get {
                key: b"hello".to_vec(),
            },
            Operation::Get {
                key: b"foobar".to_vec(),
            },
        ];

        let responses: Vec<_> = client
            .execute_batch(&operations)
            .into_iter()
            .map(Result::unwrap)
            .collect();

        assert_eq!(
            responses,
            vec![
                Response::Value(Some(b"second".to_vec())),
                Response::Value(Some(b"first".to_vec())),
                Response::Value(Some(b"second".to_vec())),
                Response::Value(Some(b"first".to_vec())),
            ]
        );
    });
}

#[test]
fn preserves_shared_batch_errors() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();

    let cluster = ClusterConfig::balanced(
        NonZeroU32::MIN,
        vec![NodeConfig {
            id: 0,
            address: listener.local_addr().unwrap(),
        }],
    )
    .unwrap();

    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();

        stream.set_read_timeout(Some(TIMEOUT)).unwrap();

        let mut input = Vec::new();

        assert!(read_frame(&mut stream, &mut input).unwrap());
    });

    let mut client = ClusterClient::new(cluster);

    let responses = client.execute_batch(&[
        Operation::Get {
            key: b"first".to_vec(),
        },
        Operation::Get {
            key: b"second".to_vec(),
        },
    ]);

    match responses.as_slice() {
        [
            Err(ClientError::Batch(first)),
            Err(ClientError::Batch(second)),
        ] => {
            assert!(Arc::ptr_eq(first, second));

            assert!(matches!(first.as_ref(), ClientError::Disconnected));
        }
        _ => panic!("expected shared batch errors"),
    }

    server.join().unwrap();
}

fn configuration(first: &TcpListener, second: &TcpListener) -> ClusterConfig {
    ClusterConfig::balanced(
        NonZeroU32::new(16).unwrap(),
        vec![
            NodeConfig {
                id: 0,
                address: first.local_addr().unwrap(),
            },
            NodeConfig {
                id: 1,
                address: second.local_addr().unwrap(),
            },
        ],
    )
    .unwrap()
}

fn serve_gets(listener: TcpListener, key: &[u8], value: &[u8], count: usize) {
    let (mut stream, _) = listener.accept().unwrap();

    stream.set_read_timeout(Some(TIMEOUT)).unwrap();

    let mut input = Vec::new();
    let mut output = [0; 128];

    for _ in 0..count {
        assert!(read_frame(&mut stream, &mut input).unwrap());

        let request: Request<'_> = decode(&input).unwrap();

        assert_eq!(request, Request::Single(WireOperation::Get { key }));

        let reply = Reply::Single(WireResponse::Value { value });

        let length = reply.encode_into(&mut output).unwrap();

        write_frame(&mut stream, &output[..length]).unwrap();
    }
}

fn serve_batch(
    listener: TcpListener,
    key: &[u8],
    value: &[u8],
    ready: mpsc::Sender<()>,
    wait: mpsc::Receiver<()>,
) {
    let (mut stream, _) = listener.accept().unwrap();

    stream.set_read_timeout(Some(TIMEOUT)).unwrap();

    let mut input = Vec::new();
    let mut output = [0; 128];

    assert!(read_frame(&mut stream, &mut input).unwrap());

    let request: Request<'_> = decode(&input).unwrap();

    assert_eq!(
        request,
        Request::Batch(vec![WireOperation::Get { key }, WireOperation::Get { key },])
    );

    // Both nodes must receive their requests before either
    // returns a response.
    ready.send(()).unwrap();
    wait.recv_timeout(TIMEOUT).unwrap();

    let reply = Reply::Batch(vec![
        WireResponse::Value { value },
        WireResponse::Value { value },
    ]);

    let length = reply.encode_into(&mut output).unwrap();

    write_frame(&mut stream, &output[..length]).unwrap();
}
