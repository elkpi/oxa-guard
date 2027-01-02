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

    let _logging_guard = oxa_guard::logging::init(&config.logging)?;
    config.log_ignored_fields();

    server::run(config).await
}
