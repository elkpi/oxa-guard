use std::path::PathBuf;

use clap::Parser;
use oxa_guard::config::Config;
use oxa_guard::server;

#[derive(Debug, Parser)]
#[command(name = "oxa-guard", version, about)]
struct Args {
    /// Path to the TOML configuration file
    #[arg(long, default_value = "oxa-guard.toml")]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let config = Config::load(&args.config)?;

    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(&config.logging.level));
    let subscriber = tracing_subscriber::fmt().with_env_filter(env_filter);
    if config.logging.format == "json" {
        subscriber.json().init();
    } else {
        subscriber.init();
    }

    server::run(config).await
}
