use ori::{Batch, Client, ClientError};

fn main() -> Result<(), ClientError> {
    let mut client = Client::connect("127.0.0.1:7400")?;

    client.put("hello", "world")?;

    let value = client.get("hello")?;

    println!(
        "GET hello: {:?}",
        value.as_deref().map(String::from_utf8_lossy)
    );

    let deleted = client.delete("hello")?;

    println!("DELETE hello: {deleted}");

    let batch = Batch::new()
        .put("name", "ori")
        .get("name")
        .delete("name")
        .get("name");

    let responses = client.execute_batch(batch)?;

    println!("Batch responses:");

    for response in responses {
        println!("  {response:?}");
    }

    Ok(())
}
