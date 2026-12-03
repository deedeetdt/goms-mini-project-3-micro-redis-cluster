use clap::Parser;
use micro_redis_cluster::{storage::Storage, wire};
use std::{io, sync::Arc};
#[derive(Parser)]
struct Options {
    #[arg(long)]
    listen: String,
    #[arg(long)]
    standalone: bool,
}
#[tokio::main(worker_threads = 4)]
async fn main() -> io::Result<()> {
    let o = Options::parse();
    let storage = Arc::new(Storage::new(o.standalone));
    wire::serve(&o.listen, move |mut conn| {
        let node = storage.clone();
        async move {
            while let Some(args) = conn.receive().await? {
                let reply = if matches!(args[0].as_slice(), b"GIVE" | b"TAKE" | b"FORGET") {
                    let node = node.clone();
                    tokio::task::spawn_blocking(move || node.handle(args)).await?
                } else {
                    node.handle(args)
                };
                conn.send(&reply).await?;
            }
            Ok(())
        }
    })
    .await
}
