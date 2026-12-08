use std::env;
use std::io;

use ori::Server;

fn main() -> io::Result<()> {
    let address = env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:7400".to_owned());

    let server = Server::bind(address)?;

    println!("ori listening on {}", server.local_addr()?);

    server.run()
}
