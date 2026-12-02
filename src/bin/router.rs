use clap::Parser;
#[derive(Parser)]
struct Options {
    #[arg(long)]
    listen: String,
    #[arg(long)]
    coordinator: String,
}
#[tokio::main(worker_threads = 4)]
async fn main() -> std::io::Result<()> {
    let o = Options::parse();
    micro_redis_cluster::router::listen(&o.listen, o.coordinator).await
}
