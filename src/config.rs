use anyhow::Result;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum TradingMode {
    Mock,
    Live,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum MarketKind {
    Spot,
    Futures,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct PairEntry {
    pub symbol: String,
    pub market: MarketKind,
    pub strategies: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct ScannerConfig {
    pub enabled: bool,
    pub interval_secs: u64,
    pub min_quote_volume_usdt: Decimal,
    pub min_abs_price_change_pct: Decimal,
    pub max_dynamic_pairs: usize,
    pub markets: Vec<MarketKind>,
    pub dynamic_strategies: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct RiskConfig {
    pub max_order_notional_usdt: Decimal,
    pub max_position_notional_usdt: Decimal,
    pub max_open_positions: usize,
    pub max_daily_drawdown_pct: Decimal,
    pub futures_leverage: u32,
    pub futures_isolated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct BotConfig {
    pub mode: TradingMode,
    #[serde(default)]
    pub testnet: bool,
    #[serde(skip)]
    pub api_key: Option<String>,
    #[serde(skip)]
    pub api_secret: Option<String>,
    #[serde(default)]
    pub static_pairs: Vec<PairEntry>,
    pub scanner: ScannerConfig,
    pub risk: RiskConfig,
    #[serde(default = "default_candle_interval")]
    pub candle_interval_secs: u64,
}

fn default_candle_interval() -> u64 {
    60
}

impl BotConfig {
    pub fn from_toml_str(
        raw: &str,
        api_key: Option<String>,
        api_secret: Option<String>,
        testnet: bool,
    ) -> Result<Self> {
        let mut cfg: Self = toml::from_str(raw)?;
        cfg.testnet = testnet;
        cfg.api_key = api_key.filter(|k| !k.trim().is_empty());
        cfg.api_secret = api_secret.filter(|s| !s.trim().is_empty());

        if cfg.mode == TradingMode::Live
            && (cfg.api_key.is_none() || cfg.api_secret.is_none())
        {
            anyhow::bail!(
                "live trading mode requires non-empty BINANCE_API_KEY and BINANCE_API_SECRET"
            );
        }

        Ok(cfg)
    }

    pub fn load(path: &Path) -> Result<Self> {
        dotenvy::dotenv().ok();
        let raw = std::fs::read_to_string(path)?;
        let api_key = std::env::var("BINANCE_API_KEY").ok();
        let api_secret = std::env::var("BINANCE_API_SECRET").ok();
        let testnet = std::env::var("BINANCE_TESTNET")
            .ok()
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(true);
        Self::from_toml_str(&raw, api_key, api_secret, testnet)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MOCK_TOML: &str = r#"
mode = "mock"
candle_interval_secs = 60

[[static_pairs]]
symbol = "BTCUSDT"
market = "spot"
strategies = ["grid"]

[scanner]
enabled = true
interval_secs = 300
min_quote_volume_usdt = "5000000"
min_abs_price_change_pct = "2.5"
max_dynamic_pairs = 5
markets = ["spot", "futures"]
dynamic_strategies = ["trend_momentum"]

[risk]
max_order_notional_usdt = "100"
max_position_notional_usdt = "500"
max_open_positions = 5
max_daily_drawdown_pct = "5.0"
futures_leverage = 3
futures_isolated = true
"#;

    #[test]
    fn test_mock_config_loads_without_api_keys() {
        let cfg = BotConfig::from_toml_str(MOCK_TOML, None, None, true).expect("mock should load");
        assert_eq!(cfg.mode, TradingMode::Mock);
        assert!(cfg.testnet);
        assert_eq!(cfg.static_pairs.len(), 1);
    }

    #[test]
    fn test_live_config_rejects_missing_credentials() {
        let live_toml = MOCK_TOML.replace(r#"mode = "mock""#, r#"mode = "live""#);
        assert!(BotConfig::from_toml_str(&live_toml, None, None, true).is_err());
        assert!(
            BotConfig::from_toml_str(&live_toml, Some("".into()), Some("sec".into()), true).is_err()
        );
    }

    #[test]
    fn test_example_config_file_parses() {
        let raw = std::fs::read_to_string("config.example.toml").expect("read config.example.toml");
        let cfg = BotConfig::from_toml_str(&raw, None, None, true).expect("example parses");
        assert_eq!(cfg.mode, TradingMode::Mock);
        assert_eq!(cfg.static_pairs.len(), 2);
    }
}
