use clap::Parser;
#[derive(Parser)]
struct Options {
    #[arg(long)]
    listen: String,
    #[arg(long, default_value_t = 100)]
    vnodes: usize,
}
#[tokio::main(worker_threads = 4)]
async fn main() -> std::io::Result<()> {
    let o = Options::parse();
    micro_redis_cluster::coordinator::Coordinator::listen(&o.listen, o.vnodes).await
}
