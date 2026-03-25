use std::net::SocketAddr;

use anyhow::{Context, Result};
use clap::Parser;
use vl_server::{ServerConfig, ServerHandle};

#[derive(Debug, Parser)]
struct Args {
    #[arg(long, default_value = "0.0.0.0:9000")]
    listen: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt().with_env_filter("info").init();
    let args = Args::parse();
    let listen: SocketAddr = args
        .listen
        .parse()
        .with_context(|| format!("invalid listen address: {}", args.listen))?;
    ServerHandle::new().run(ServerConfig { listen }).await
}
