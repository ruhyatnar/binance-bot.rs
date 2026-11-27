use anyhow::Result;
use binance_bot::config::BotConfig;
use binance_bot::supervisor::UniverseSupervisor;
use std::path::PathBuf;
use tracing_subscriber::EnvFilter;

#[derive(Debug, PartialEq, Eq)]
enum CliCommand {
    Setup,
    Help,
    Run(PathBuf),
}

fn parse_cli_args(args: impl IntoIterator<Item = String>) -> Result<CliCommand> {
    let mut iter = args.into_iter().peekable();
    if matches!(iter.peek().map(String::as_str), Some("setup" | "keygen")) {
        iter.next();
        if let Some(extra) = iter.next() {
            anyhow::bail!("unexpected argument '{extra}' after setup");
        }
        return Ok(CliCommand::Setup);
    }

    let mut config_path: Option<PathBuf> = None;
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "-h" | "--help" => return Ok(CliCommand::Help),
            "--config" => {
                let val = iter
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--config requires a file path"))?;
                if val.trim().is_empty() {
                    anyhow::bail!("--config path must not be empty");
                }
                config_path = Some(PathBuf::from(val));
            }
            _ if arg.starts_with("--config=") => {
                let val = &arg["--config=".len()..];
                if val.trim().is_empty() {
                    anyhow::bail!("--config= path must not be empty");
                }
                config_path = Some(PathBuf::from(val));
            }
            other => anyhow::bail!("unknown argument '{other}'. Use --help for usage."),
        }
    }

    Ok(CliCommand::Run(
        config_path.unwrap_or_else(|| PathBuf::from("config.toml")),
    ))
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,binance_bot=debug")),
        )
        .init();

    match parse_cli_args(std::env::args().skip(1))? {
        CliCommand::Setup => binance_bot::setup::run_setup_wizard().await,
        CliCommand::Help => {
            println!("Usage: binance-bot [setup | keygen | --config <path>]");
            Ok(())
        }
        CliCommand::Run(path) => {
            if !path.exists() {
                anyhow::bail!(
                    "config file '{}' not found. Copy config.example.toml to config.toml or pass --config <path>.",
                    path.display()
                );
            }
            let config = BotConfig::load(&path)?;
            UniverseSupervisor::run(config).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_cli_args() {
        assert_eq!(parse_cli_args([]).unwrap(), CliCommand::Run(PathBuf::from("config.toml")));
        assert_eq!(parse_cli_args(["setup".into()]).unwrap(), CliCommand::Setup);
        assert_eq!(parse_cli_args(["--help".into()]).unwrap(), CliCommand::Help);
        assert_eq!(
            parse_cli_args(["--config".into(), "my.toml".into()]).unwrap(),
            CliCommand::Run(PathBuf::from("my.toml"))
        );
        assert_eq!(
            parse_cli_args(["--config=my.toml".into()]).unwrap(),
            CliCommand::Run(PathBuf::from("my.toml"))
        );
        assert!(parse_cli_args(["--config".into()]).is_err());
        assert!(parse_cli_args(["--unknown".into()]).is_err());
    }
}
