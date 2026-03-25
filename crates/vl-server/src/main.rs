use anyhow::Result;
use clap::Parser;

#[derive(Debug, Parser)]
struct Args {
    #[arg(long, default_value = "0.0.0.0:9000")]
    listen: String,
}

fn main() -> Result<()> {
    let _ = Args::parse();
    tracing_subscriber::fmt().with_env_filter("info").init();
    tracing::info!("vl-server skeleton is ready");
    Ok(())
}
