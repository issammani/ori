use kata::{Decode, Encode};
use ori::{Batch, Client, ClientError};

#[derive(Debug, Encode, Decode)]
struct User {
    id: u64,
    name: String,
}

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

    let responses = client.execute_batch(batch);

    println!("Batch responses:");

    for response in responses {
        println!("  {response:?}");
    }

    let user = User {
        id: 42,
        name: "Alice".into(),
    };

    client.put_encoded("user:42", &user)?;

    let user = client.get_decoded::<User>("user:42")?;

    println!("GET user:42: {user:?}");

    let batch = Batch::new().put_encoded("counter", &42_u64)?.get("counter");

    for response in client.execute_batch(batch) {
        println!("  {response:?}");
    }

    Ok(())
}
