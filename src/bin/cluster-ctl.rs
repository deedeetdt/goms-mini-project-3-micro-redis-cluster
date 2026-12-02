use clap::{Parser, Subcommand};
use micro_redis_cluster::wire::{self, Frame, words};
use std::io;
#[derive(Parser)]
struct Options {
    #[arg(long)]
    coordinator: String,
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    Status,
    AddNode { addr: String },
    RemoveNode { addr: String },
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let o = Options::parse();
    let args = match o.command {
        Command::Status => words(&["status"]),
        Command::AddNode { addr } => words(&["add-node", &addr]),
        Command::RemoveNode { addr } => words(&["remove-node", &addr]),
    };
    match wire::rpc(&o.coordinator, args).await? {
        Frame::Error(e) => Err(io::Error::other(e.to_string())),
        Frame::BulkString(b) => {
            print!("{}", String::from_utf8_lossy(&b));
            Ok(())
        }
        Frame::SimpleString(s) => {
            println!("{}", String::from_utf8_lossy(&s));
            Ok(())
        }
        _ => Err(io::Error::other("invalid ctl response")),
    }
}
