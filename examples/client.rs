use ori::{Client, ClientError, Operation};

fn main() -> Result<(), ClientError> {
    let mut client = Client::connect("127.0.0.1:7400")?;

    client.put(b"hello", b"world")?;

    let value = client.get(b"hello")?;

    println!(
        "GET hello: {:?}",
        value.as_deref().map(String::from_utf8_lossy)
    );

    let deleted = client.delete(b"hello")?;

    println!("DELETE hello: {deleted}");

    let operations = vec![
        Operation::Put {
            key: b"name".to_vec(),
            value: b"ori".to_vec(),
        },
        Operation::Get {
            key: b"name".to_vec(),
        },
        Operation::Delete {
            key: b"name".to_vec(),
        },
        Operation::Get {
            key: b"name".to_vec(),
        },
    ];

    let responses = client.execute_batch(&operations)?;

    println!("Batch responses:");

    for response in responses {
        println!("  {response:?}");
    }

    Ok(())
}
