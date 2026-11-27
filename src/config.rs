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

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct BotConfig {
    pub mode: TradingMode,
    #[serde(default)]
    pub testnet: bool,
    #[serde(skip)]
    pub api_key: Option<String>,
    #[serde(skip)]
    pub api_secret: Option<String>,
    #[serde(skip)]
    pub private_key_path: Option<String>,
    #[serde(skip)]
    pub private_key_passphrase: Option<String>,
    #[serde(skip)]
    pub futures_api_key: Option<String>,
    #[serde(skip)]
    pub futures_api_secret: Option<String>,
    #[serde(default)]
    pub static_pairs: Vec<PairEntry>,
    pub scanner: ScannerConfig,
    pub risk: RiskConfig,
    #[serde(default = "default_candle_interval")]
    pub candle_interval_secs: u64,
}

impl std::fmt::Debug for BotConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BotConfig")
            .field("mode", &self.mode)
            .field("testnet", &self.testnet)
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .field("api_secret", &self.api_secret.as_ref().map(|_| "[REDACTED]"))
            .field("private_key_path", &self.private_key_path)
            .field(
                "private_key_passphrase",
                &self.private_key_passphrase.as_ref().map(|_| "[REDACTED]"),
            )
            .field(
                "futures_api_key",
                &self.futures_api_key.as_ref().map(|_| "[REDACTED]"),
            )
            .field(
                "futures_api_secret",
                &self.futures_api_secret.as_ref().map(|_| "[REDACTED]"),
            )
            .field("static_pairs", &self.static_pairs)
            .field("scanner", &self.scanner)
            .field("risk", &self.risk)
            .field("candle_interval_secs", &self.candle_interval_secs)
            .finish()
    }
}

fn default_candle_interval() -> u64 {
    60
}

pub const KNOWN_STRATEGIES: &[&str] = &["trend_momentum", "grid", "smart_dca"];

impl BotConfig {
    pub fn from_toml_str(
        raw: &str,
        api_key: Option<String>,
        api_secret: Option<String>,
        private_key_path: Option<String>,
        private_key_passphrase: Option<String>,
        testnet: bool,
    ) -> Result<Self> {
        let mut cfg: Self = toml::from_str(raw)?;
        cfg.testnet = testnet;
        cfg.api_key = api_key.filter(|k| !k.trim().is_empty());
        cfg.api_secret = api_secret.filter(|s| !s.trim().is_empty());
        cfg.private_key_path = private_key_path.filter(|p| !p.trim().is_empty());
        cfg.private_key_passphrase = private_key_passphrase.filter(|p| !p.trim().is_empty());

        if cfg.candle_interval_secs == 0 {
            anyhow::bail!("candle_interval_secs must be > 0");
        }
        if cfg.scanner.min_quote_volume_usdt < Decimal::ZERO
            || cfg.scanner.min_abs_price_change_pct < Decimal::ZERO
        {
            anyhow::bail!("scanner thresholds must be >= 0");
        }
        if cfg.risk.max_order_notional_usdt <= Decimal::ZERO
            || cfg.risk.max_position_notional_usdt <= Decimal::ZERO
            || cfg.risk.max_daily_drawdown_pct < Decimal::ZERO
            || cfg.risk.futures_leverage < 1
        {
            anyhow::bail!("risk limits must be positive (and max_daily_drawdown_pct >= 0)");
        }

        for pair in &cfg.static_pairs {
            if !pair.symbol.to_ascii_uppercase().ends_with("USDT") {
                anyhow::bail!(
                    "unsupported static_pair '{}': only USDT-quoted pairs are supported",
                    pair.symbol
                );
            }
            for s in &pair.strategies {
                if !KNOWN_STRATEGIES.contains(&s.as_str()) {
                    anyhow::bail!("unknown strategy '{s}' in static_pair '{}'", pair.symbol);
                }
            }
        }
        for s in &cfg.scanner.dynamic_strategies {
            if !KNOWN_STRATEGIES.contains(&s.as_str()) {
                anyhow::bail!("unknown strategy '{s}' in scanner.dynamic_strategies");
            }
        }

        if cfg.mode == TradingMode::Live {
            if cfg.api_key.is_none() {
                anyhow::bail!("live trading mode requires non-empty BINANCE_API_KEY");
            }
            if cfg.api_secret.is_none() && cfg.private_key_path.is_none() {
                anyhow::bail!(
                    "live trading mode requires BINANCE_API_SECRET or BINANCE_PRIVATE_KEY_PATH"
                );
            }
            if let Some(ref path) = cfg.private_key_path {
                if !Path::new(path).exists() {
                    anyhow::bail!("BINANCE_PRIVATE_KEY_PATH does not exist: {path}");
                }
            }
        }

        Ok(cfg)
    }

    pub fn load(path: &Path) -> Result<Self> {
        dotenvy::dotenv().ok();
        let raw = std::fs::read_to_string(path)?;
        let api_key = std::env::var("BINANCE_API_KEY").ok();
        let api_secret = std::env::var("BINANCE_API_SECRET").ok();
        let private_key_path = std::env::var("BINANCE_PRIVATE_KEY_PATH").ok();
        let private_key_passphrase = std::env::var("BINANCE_PRIVATE_KEY_PASSPHRASE").ok();
        let testnet = std::env::var("BINANCE_TESTNET")
            .ok()
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(true);
        let mut cfg = Self::from_toml_str(
            &raw,
            api_key,
            api_secret,
            private_key_path,
            private_key_passphrase,
            testnet,
        )?;
        cfg.futures_api_key = std::env::var("BINANCE_FUTURES_API_KEY")
            .ok()
            .filter(|k| !k.trim().is_empty());
        cfg.futures_api_secret = std::env::var("BINANCE_FUTURES_API_SECRET")
            .ok()
            .filter(|s| !s.trim().is_empty());
        Ok(cfg)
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
        let cfg = BotConfig::from_toml_str(MOCK_TOML, None, None, None, None, true)
            .expect("mock should load");
        assert_eq!(cfg.mode, TradingMode::Mock);
        assert!(cfg.testnet);
        assert_eq!(cfg.static_pairs.len(), 1);
    }

    #[test]
    fn test_live_config_rejects_missing_credentials() {
        let live_toml = MOCK_TOML.replace(r#"mode = "mock""#, r#"mode = "live""#);
        assert!(BotConfig::from_toml_str(&live_toml, None, None, None, None, true).is_err());
        assert!(
            BotConfig::from_toml_str(
                &live_toml,
                Some("".into()),
                Some("sec".into()),
                None,
                None,
                true
            )
            .is_err()
        );
        assert!(
            BotConfig::from_toml_str(
                &live_toml,
                Some("key".into()),
                None,
                Some("/nonexistent/key.pem".into()),
                None,
                true
            )
            .is_err()
        );
    }

    #[test]
    fn test_live_config_accepts_existing_ed25519_key_and_redacts_debug() {
        let live_toml = MOCK_TOML.replace(r#"mode = "mock""#, r#"mode = "live""#);
        let cfg = BotConfig::from_toml_str(
            &live_toml,
            Some("my-secret-api-key".into()),
            Some("my-hmac-secret".into()),
            None,
            Some("my-pass".into()),
            true,
        )
        .expect("live with hmac should load");
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("my-secret-api-key"));
        assert!(!dbg.contains("my-hmac-secret"));
        assert!(!dbg.contains("my-pass"));
        assert!(dbg.contains("[REDACTED]"));

        let ed_cfg = BotConfig::from_toml_str(
            &live_toml,
            Some("my-key".into()),
            None,
            Some("Cargo.toml".into()),
            None,
            true,
        )
        .expect("live with existing private_key_path should load");
        assert!(ed_cfg.private_key_path.is_some());
    }

    #[test]
    fn test_rejects_non_usdt_static_pair() {
        let bad_toml = MOCK_TOML.replace("BTCUSDT", "ETHBTC");
        assert!(BotConfig::from_toml_str(&bad_toml, None, None, None, None, true).is_err());
    }

    #[test]
    fn test_example_config_file_parses() {
        let raw = std::fs::read_to_string("config.example.toml").expect("read config.example.toml");
        let cfg = BotConfig::from_toml_str(&raw, None, None, None, None, true)
            .expect("example parses");
        assert_eq!(cfg.mode, TradingMode::Mock);
        assert_eq!(cfg.static_pairs.len(), 2);
        assert!(cfg.static_pairs.iter().all(|p| p.market == MarketKind::Spot));
    }

    #[test]
    fn test_rejects_unknown_strategy_and_invalid_limits() {
        let bad_strat = MOCK_TOML.replace(r#"strategies = ["grid"]"#, r#"strategies = ["typo_strat"]"#);
        assert!(BotConfig::from_toml_str(&bad_strat, None, None, None, None, true).is_err());

        let bad_dyn = MOCK_TOML.replace(
            r#"dynamic_strategies = ["trend_momentum"]"#,
            r#"dynamic_strategies = ["bad_dyn"]"#,
        );
        assert!(BotConfig::from_toml_str(&bad_dyn, None, None, None, None, true).is_err());

        let zero_interval = MOCK_TOML.replace("candle_interval_secs = 60", "candle_interval_secs = 0");
        assert!(BotConfig::from_toml_str(&zero_interval, None, None, None, None, true).is_err());

        let neg_order = MOCK_TOML.replace(
            r#"max_order_notional_usdt = "100""#,
            r#"max_order_notional_usdt = "-5""#,
        );
        assert!(BotConfig::from_toml_str(&neg_order, None, None, None, None, true).is_err());
    }
}
