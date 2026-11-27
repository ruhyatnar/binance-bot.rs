use anyhow::Result;
use binance_bot::config::BotConfig;
use binance_bot::supervisor::UniverseSupervisor;
use std::path::PathBuf;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,binance_bot=debug")),
        )
        .init();

    let mut args = std::env::args().skip(1).peekable();
    if matches!(args.peek().map(String::as_str), Some("setup" | "keygen")) {
        return binance_bot::setup::run_setup_wizard().await;
    }

    let mut config_path: Option<PathBuf> = None;
    while let Some(arg) = args.next() {
        if arg == "--config" {
            config_path = args.next().map(PathBuf::from);
        }
    }

    let path = config_path.unwrap_or_else(|| {
        let default = PathBuf::from("config.toml");
        if default.exists() {
            default
        } else {
            PathBuf::from("config.example.toml")
        }
    });

    let config = BotConfig::load(&path)?;
    UniverseSupervisor::run(config).await
}
