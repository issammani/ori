use std::env;
use std::io;
use std::num::NonZeroU32;
use std::thread;

use ori::Server;

fn main() -> io::Result<()> {
    let address = env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:7400".to_owned());

    let shard_count = NonZeroU32::new(256).unwrap();

    let worker_count = thread::available_parallelism()
        .ok()
        .and_then(|count| NonZeroU32::new(count.get() as u32))
        .unwrap_or(NonZeroU32::MIN);

    let server = Server::bind(&address, shard_count, worker_count, 64)?;

    println!("ori listening on {}", server.local_addr()?);
    println!("Shards: {shard_count}");
    println!("Workers: {worker_count}");

    server.run()
}
