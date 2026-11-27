use anyhow::Result;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum MarketKind {
    Spot,
    Futures,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PairEntry {
    pub symbol: String,
    pub market: MarketKind,
    pub strategies: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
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
#[serde(deny_unknown_fields)]
pub struct RiskConfig {
    pub max_order_notional_usdt: Decimal,
    pub max_position_notional_usdt: Decimal,
    pub max_open_positions: usize,
    pub max_daily_drawdown_pct: Decimal,
    pub futures_leverage: u32,
    pub futures_isolated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct StrategyParamsConfig {
    pub trend_fast_ema: usize,
    pub trend_slow_ema: usize,
    pub trend_rsi_period: usize,
    pub grid_spacing_pct: Decimal,
    pub grid_levels: usize,
    pub dca_step_pct: Decimal,
    pub dca_take_profit_pct: Decimal,
    pub dca_cooldown_secs: i64,
    pub dca_max_steps: usize,
}

impl Default for StrategyParamsConfig {
    fn default() -> Self {
        Self {
            trend_fast_ema: 9,
            trend_slow_ema: 21,
            trend_rsi_period: 14,
            grid_spacing_pct: rust_decimal_macros::dec!(0.005),
            grid_levels: 3,
            dca_step_pct: rust_decimal_macros::dec!(0.02),
            dca_take_profit_pct: rust_decimal_macros::dec!(0.03),
            dca_cooldown_secs: 60,
            dca_max_steps: 5,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BotConfig {
    #[serde(skip)]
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
    #[serde(default)]
    pub strategies: StrategyParamsConfig,
}

impl std::fmt::Debug for BotConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BotConfig")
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
            .field("strategies", &self.strategies)
            .finish()
    }
}

fn default_candle_interval() -> u64 {
    60
}

pub const KNOWN_STRATEGIES: &[&str] = &["trend_momentum", "grid", "smart_dca"];
pub const SUPPORTED_CANDLE_INTERVALS_SECS: &[u64] = &[60, 180, 300, 900, 1800, 3600, 7200, 14400];

pub fn parse_testnet_env(raw: Option<&str>) -> Result<bool> {
    let Some(v) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(true);
    };
    match v.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" => Ok(true),
        "0" | "false" | "no" => Ok(false),
        _ => anyhow::bail!(
            "invalid BINANCE_TESTNET value '{v}': expected true/false/1/0/yes/no"
        ),
    }
}

fn validate_strategy_conflicts(strategies: &[String], has_spot: bool, label: &str) -> Result<()> {
    let has = |name: &str| strategies.iter().any(|s| s == name);
    if has("smart_dca") && has("trend_momentum") {
        anyhow::bail!("{label} combines conflicting strategies 'smart_dca' and 'trend_momentum'");
    }
    if has("smart_dca") && has("grid") {
        anyhow::bail!("{label} combines conflicting strategies 'smart_dca' and 'grid'");
    }
    if has_spot && has("grid") && has("trend_momentum") {
        anyhow::bail!(
            "{label} combines conflicting strategies 'grid' and 'trend_momentum' on Spot"
        );
    }
    Ok(())
}

fn validate_key_pair(
    api_key: &Option<String>,
    api_secret: &Option<String>,
    private_key_path: &Option<String>,
    label: &str,
) -> Result<()> {
    if api_key.is_none() {
        anyhow::bail!("{label} trading requires non-empty API key");
    }
    if api_secret.is_none() && private_key_path.is_none() {
        anyhow::bail!("{label} trading requires API secret or private_key_path");
    }
    if let Some(path) = private_key_path {
        let pem = std::fs::read_to_string(path).map_err(|e| {
            anyhow::anyhow!("BINANCE_PRIVATE_KEY_PATH '{path}' cannot be opened: {e}")
        })?;
        if !pem.contains("BEGIN ") || !pem.contains("PRIVATE KEY") {
            anyhow::bail!("BINANCE_PRIVATE_KEY_PATH '{path}' does not look like a PEM private key");
        }
    }
    Ok(())
}

impl BotConfig {
    #[allow(clippy::too_many_arguments)]
    pub fn from_toml_str(
        raw: &str,
        api_key: Option<String>,
        api_secret: Option<String>,
        private_key_path: Option<String>,
        private_key_passphrase: Option<String>,
        testnet: bool,
    ) -> Result<Self> {
        Self::from_toml_str_with_futures(
            raw,
            api_key,
            api_secret,
            private_key_path,
            private_key_passphrase,
            None,
            None,
            testnet,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn from_toml_str_with_futures(
        raw: &str,
        api_key: Option<String>,
        api_secret: Option<String>,
        private_key_path: Option<String>,
        private_key_passphrase: Option<String>,
        futures_api_key: Option<String>,
        futures_api_secret: Option<String>,
        testnet: bool,
    ) -> Result<Self> {
        let mut cfg: Self = toml::from_str(raw)?;
        cfg.testnet = testnet;
        cfg.api_key = api_key.map(|s| s.trim().to_string()).filter(|k| !k.is_empty());
        cfg.api_secret = api_secret.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
        cfg.private_key_path = private_key_path
            .map(|s| s.trim().to_string())
            .filter(|p| !p.is_empty());
        cfg.private_key_passphrase = private_key_passphrase
            .map(|s| s.trim().to_string())
            .filter(|p| !p.is_empty());
        cfg.futures_api_key = futures_api_key
            .map(|s| s.trim().to_string())
            .filter(|k| !k.is_empty());
        cfg.futures_api_secret = futures_api_secret
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        if !SUPPORTED_CANDLE_INTERVALS_SECS.contains(&cfg.candle_interval_secs) {
            anyhow::bail!(
                "unsupported candle_interval_secs {}: expected one of {:?}",
                cfg.candle_interval_secs,
                SUPPORTED_CANDLE_INTERVALS_SECS
            );
        }
        if cfg.scanner.min_quote_volume_usdt < Decimal::ZERO
            || cfg.scanner.min_abs_price_change_pct < Decimal::ZERO
        {
            anyhow::bail!("scanner thresholds must be >= 0");
        }
        if cfg.risk.max_order_notional_usdt <= Decimal::ZERO
            || cfg.risk.max_position_notional_usdt <= Decimal::ZERO
            || cfg.risk.max_order_notional_usdt > cfg.risk.max_position_notional_usdt
            || cfg.risk.max_open_positions == 0
            || cfg.risk.max_daily_drawdown_pct < Decimal::ZERO
            || cfg.risk.max_daily_drawdown_pct > Decimal::from(100)
            || !(1..=125).contains(&cfg.risk.futures_leverage)
        {
            anyhow::bail!(
                "invalid risk limits: ensure positive notionals with max_order <= max_position, max_open_positions >= 1, drawdown in [0, 100], leverage in [1, 125]"
            );
        }

        if cfg.strategies.trend_fast_ema == 0
            || cfg.strategies.trend_fast_ema >= cfg.strategies.trend_slow_ema
            || cfg.strategies.trend_slow_ema > crate::market_data::MAX_CANDLE_HISTORY
            || cfg.strategies.trend_rsi_period < 2
            || cfg.strategies.trend_rsi_period >= crate::market_data::MAX_CANDLE_HISTORY
            || cfg.strategies.grid_spacing_pct <= Decimal::ZERO
            || cfg.strategies.grid_levels == 0
            || cfg
                .strategies
                .grid_spacing_pct
                .checked_mul(Decimal::from(cfg.strategies.grid_levels))
                .is_none_or(|v| v >= Decimal::ONE)
            || cfg.strategies.dca_step_pct <= Decimal::ZERO
            || cfg.strategies.dca_step_pct >= Decimal::ONE
            || cfg.strategies.dca_take_profit_pct <= Decimal::ZERO
            || cfg.strategies.dca_cooldown_secs < 1
            || cfg.strategies.dca_max_steps == 0
        {
            anyhow::bail!(
                "invalid [strategies] parameters: check EMA periods (<= {}), RSI in [2, {}), grid spacing*levels < 1, 0 < dca_step_pct < 1, positive TP/levels, dca_cooldown_secs >= 1, dca_max_steps >= 1",
                crate::market_data::MAX_CANDLE_HISTORY,
                crate::market_data::MAX_CANDLE_HISTORY,
            );
        }

        for pair in &cfg.static_pairs {
            let upper = pair.symbol.to_ascii_uppercase();
            if upper.len() <= 4 || !upper.ends_with("USDT") {
                anyhow::bail!(
                    "unsupported static_pair '{}': only non-empty base + USDT pairs are supported",
                    pair.symbol
                );
            }
            if pair.strategies.is_empty() {
                anyhow::bail!("static_pair '{}' must specify at least one strategy", pair.symbol);
            }
            for s in &pair.strategies {
                if !KNOWN_STRATEGIES.contains(&s.as_str()) {
                    anyhow::bail!("unknown strategy '{s}' in static_pair '{}'", pair.symbol);
                }
            }
            validate_strategy_conflicts(
                &pair.strategies,
                pair.market == MarketKind::Spot,
                &format!("static_pair '{}'", pair.symbol),
            )?;
        }
        if cfg.scanner.enabled && cfg.scanner.dynamic_strategies.is_empty() {
            anyhow::bail!("scanner.dynamic_strategies must not be empty when scanner is enabled");
        }
        for s in &cfg.scanner.dynamic_strategies {
            if !KNOWN_STRATEGIES.contains(&s.as_str()) {
                anyhow::bail!("unknown strategy '{s}' in scanner.dynamic_strategies");
            }
        }
        validate_strategy_conflicts(
            &cfg.scanner.dynamic_strategies,
            cfg.scanner.markets.contains(&MarketKind::Spot),
            "scanner.dynamic_strategies",
        )?;

        let uses_spot = cfg.static_pairs.iter().any(|p| p.market == MarketKind::Spot)
            || (cfg.scanner.enabled && cfg.scanner.markets.contains(&MarketKind::Spot));
        let uses_futures = cfg.static_pairs.iter().any(|p| p.market == MarketKind::Futures)
            || (cfg.scanner.enabled && cfg.scanner.markets.contains(&MarketKind::Futures));

        if uses_spot || !uses_futures {
            validate_key_pair(
                &cfg.api_key,
                &cfg.api_secret,
                &cfg.private_key_path,
                "spot/default",
            )?;
        }
        if uses_futures {
            match (&cfg.futures_api_key, &cfg.futures_api_secret) {
                (Some(_), Some(_)) => {}
                (Some(fk), None) => {
                    validate_key_pair(&Some(fk.clone()), &cfg.api_secret, &cfg.private_key_path, "futures")?;
                }
                (None, Some(_)) => {
                    anyhow::bail!(
                        "BINANCE_FUTURES_API_SECRET requires BINANCE_FUTURES_API_KEY to be set"
                    );
                }
                (None, None) => {
                    validate_key_pair(
                        &cfg.api_key,
                        &cfg.api_secret,
                        &cfg.private_key_path,
                        "futures",
                    )?;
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
        let futures_api_key = std::env::var("BINANCE_FUTURES_API_KEY").ok();
        let futures_api_secret = std::env::var("BINANCE_FUTURES_API_SECRET").ok();
        let testnet = parse_testnet_env(std::env::var("BINANCE_TESTNET").ok().as_deref())?;
        Self::from_toml_str_with_futures(
            &raw,
            api_key,
            api_secret,
            private_key_path,
            private_key_passphrase,
            futures_api_key,
            futures_api_secret,
            testnet,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE_TOML: &str = r#"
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
    fn test_live_config_rejects_missing_credentials() {
        assert!(BotConfig::from_toml_str(SAMPLE_TOML, None, None, None, None, true).is_err());
        assert!(
            BotConfig::from_toml_str(
                SAMPLE_TOML,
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
                SAMPLE_TOML,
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
        let cfg = BotConfig::from_toml_str(
            SAMPLE_TOML,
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

        assert!(
            BotConfig::from_toml_str(
                SAMPLE_TOML,
                Some("my-key".into()),
                None,
                Some("Cargo.toml".into()),
                None,
                true,
            )
            .is_err(),
            "non-PEM file must be rejected"
        );

        let pem_path = std::env::temp_dir().join(format!("binance_bot_test_{}.pem", std::process::id()));
        std::fs::write(&pem_path, "-----BEGIN PRIVATE KEY-----\nMC4CAQAwBQYDK2VwBCIEIA==\n-----END PRIVATE KEY-----\n")
            .expect("write temp pem");
        let ed_cfg = BotConfig::from_toml_str(
            SAMPLE_TOML,
            Some("my-key".into()),
            None,
            Some(pem_path.to_string_lossy().into_owned()),
            None,
            true,
        )
        .expect("live with existing private_key_path should load");
        assert!(ed_cfg.private_key_path.is_some());
        let _ = std::fs::remove_file(&pem_path);
    }

    #[test]
    fn test_rejects_non_usdt_static_pair() {
        let bad_toml = SAMPLE_TOML.replace("BTCUSDT", "ETHBTC");
        assert!(
            BotConfig::from_toml_str(
                &bad_toml,
                Some("k".into()),
                Some("s".into()),
                None,
                None,
                true
            )
            .is_err()
        );
    }

    #[test]
    fn test_example_config_file_parses() {
        let raw = std::fs::read_to_string("config.example.toml").expect("read config.example.toml");
        let cfg = BotConfig::from_toml_str(
            &raw,
            Some("k".into()),
            Some("s".into()),
            None,
            None,
            true,
        )
        .expect("example parses");
        assert!(cfg.testnet);
        assert_eq!(cfg.static_pairs.len(), 2);
    }

    #[test]
    fn test_rejects_unknown_strategy_and_invalid_limits() {
        let bad_strat =
            SAMPLE_TOML.replace(r#"strategies = ["grid"]"#, r#"strategies = ["typo_strat"]"#);
        assert!(
            BotConfig::from_toml_str(
                &bad_strat,
                Some("k".into()),
                Some("s".into()),
                None,
                None,
                true
            )
            .is_err()
        );

        let bad_dyn = SAMPLE_TOML.replace(
            r#"dynamic_strategies = ["trend_momentum"]"#,
            r#"dynamic_strategies = ["bad_dyn"]"#,
        );
        assert!(
            BotConfig::from_toml_str(
                &bad_dyn,
                Some("k".into()),
                Some("s".into()),
                None,
                None,
                true
            )
            .is_err()
        );

        let zero_interval =
            SAMPLE_TOML.replace("candle_interval_secs = 60", "candle_interval_secs = 0");
        assert!(
            BotConfig::from_toml_str(
                &zero_interval,
                Some("k".into()),
                Some("s".into()),
                None,
                None,
                true
            )
            .is_err()
        );

        let neg_order = SAMPLE_TOML.replace(
            r#"max_order_notional_usdt = "100""#,
            r#"max_order_notional_usdt = "-5""#,
        );
        assert!(
            BotConfig::from_toml_str(
                &neg_order,
                Some("k".into()),
                Some("s".into()),
                None,
                None,
                true
            )
            .is_err()
        );
    }

    #[test]
    fn test_parse_testnet_env_fail_safe() {
        assert!(parse_testnet_env(None).unwrap());
        assert!(parse_testnet_env(Some("")).unwrap());
        assert!(parse_testnet_env(Some("  ")).unwrap());
        assert!(parse_testnet_env(Some("TRUE")).unwrap());
        assert!(!parse_testnet_env(Some("false")).unwrap());
        assert!(!parse_testnet_env(Some("0")).unwrap());
        assert!(parse_testnet_env(Some("tru")).is_err());
        assert!(parse_testnet_env(Some("prod")).is_err());
    }

    #[test]
    fn test_futures_only_credentials_accepted_and_partial_rejected() {
        let fut_toml = SAMPLE_TOML
            .replace(r#"market = "spot""#, r#"market = "futures""#)
            .replace(r#"markets = ["spot", "futures"]"#, r#"markets = ["futures"]"#);
        let ok = BotConfig::from_toml_str_with_futures(
            &fut_toml,
            None,
            None,
            None,
            None,
            Some("fk".into()),
            Some("fs".into()),
            true,
        );
        assert!(ok.is_ok());

        let partial = BotConfig::from_toml_str_with_futures(
            &fut_toml,
            None,
            None,
            None,
            None,
            Some("fk".into()),
            None,
            true,
        );
        assert!(partial.is_err());
    }

    #[test]
    fn test_rejects_invalid_bounds_and_bare_usdt() {
        let bare_usdt = SAMPLE_TOML.replace("BTCUSDT", "USDT");
        assert!(
            BotConfig::from_toml_str(&bare_usdt, Some("k".into()), Some("s".into()), None, None, true)
                .is_err()
        );
        let order_gt_pos = SAMPLE_TOML.replace(
            r#"max_order_notional_usdt = "100""#,
            r#"max_order_notional_usdt = "900""#,
        );
        assert!(
            BotConfig::from_toml_str(&order_gt_pos, Some("k".into()), Some("s".into()), None, None, true)
                .is_err()
        );
        let bad_interval = SAMPLE_TOML.replace("candle_interval_secs = 60", "candle_interval_secs = 45");
        assert!(
            BotConfig::from_toml_str(&bad_interval, Some("k".into()), Some("s".into()), None, None, true)
                .is_err()
        );
    }

    #[test]
    fn test_rejects_conflicting_strategies_toml_testnet_and_invalid_strategy_params() {
        let conflict = SAMPLE_TOML.replace(
            r#"strategies = ["grid"]"#,
            r#"strategies = ["smart_dca", "trend_momentum"]"#,
        );
        assert!(
            BotConfig::from_toml_str(&conflict, Some("k".into()), Some("s".into()), None, None, true)
                .is_err()
        );

        let with_testnet = format!("testnet = false\n{SAMPLE_TOML}");
        assert!(
            BotConfig::from_toml_str(&with_testnet, Some("k".into()), Some("s".into()), None, None, true)
                .is_err()
        );

        let custom_strat = format!(
            "{SAMPLE_TOML}\n[strategies]\ntrend_fast_ema = 5\ntrend_slow_ema = 15\ngrid_levels = 4\ndca_max_steps = 3\n"
        );
        let parsed = BotConfig::from_toml_str(&custom_strat, Some("k".into()), Some("s".into()), None, None, true)
            .expect("custom [strategies] should parse");
        assert_eq!(parsed.strategies.trend_fast_ema, 5);
        assert_eq!(parsed.strategies.grid_levels, 4);
        assert_eq!(parsed.strategies.dca_max_steps, 3);

        let bad_ema = format!("{SAMPLE_TOML}\n[strategies]\ntrend_fast_ema = 21\ntrend_slow_ema = 9\n");
        assert!(
            BotConfig::from_toml_str(&bad_ema, Some("k".into()), Some("s".into()), None, None, true)
                .is_err()
        );
    }

    #[test]
    fn test_rejects_unknown_nested_fields_out_of_range_strategies_and_spot_conflicts() {
        let parse = |toml_str: &str| {
            BotConfig::from_toml_str(toml_str, Some("k".into()), Some("s".into()), None, None, true)
        };

        // Unknown fields on nested tables
        assert!(parse(&format!("{SAMPLE_TOML}\n[strategies]\ntrend_ema_fast = 5\n")).is_err());
        assert!(parse(&SAMPLE_TOML.replace("futures_isolated = true", "futures_isolated = true\nextra = 1")).is_err());
        assert!(parse(&SAMPLE_TOML.replace("enabled = true", "enabled = true\nextra = 1")).is_err());
        assert!(parse(&SAMPLE_TOML.replace(r#"strategies = ["grid"]"#, "strategies = [\"grid\"]\nextra = 1")).is_err());

        // Indicator / percentage bounds
        assert!(parse(&format!("{SAMPLE_TOML}\n[strategies]\ntrend_slow_ema = 201\n")).is_err());
        assert!(parse(&format!("{SAMPLE_TOML}\n[strategies]\ntrend_rsi_period = 200\n")).is_err());
        assert!(parse(&format!("{SAMPLE_TOML}\n[strategies]\ndca_step_pct = \"1.0\"\n")).is_err());
        assert!(parse(&format!(
            "{SAMPLE_TOML}\n[strategies]\ngrid_spacing_pct = \"0.25\"\ngrid_levels = 4\n"
        ))
        .is_err());
        assert!(parse(&format!("{SAMPLE_TOML}\n[strategies]\ndca_cooldown_secs = 0\n")).is_err());
        assert!(parse(&format!(
            "{SAMPLE_TOML}\n[strategies]\ngrid_spacing_pct = \"100000000000000000000\"\ngrid_levels = 1000000000\n"
        ))
        .is_err());

        // Strategy conflicts
        assert!(parse(&SAMPLE_TOML.replace(
            r#"strategies = ["grid"]"#,
            r#"strategies = ["smart_dca", "grid"]"#
        ))
        .is_err());

        // grid + trend_momentum rejected on Spot, allowed on Futures-only
        assert!(parse(&SAMPLE_TOML.replace(
            r#"strategies = ["grid"]"#,
            r#"strategies = ["grid", "trend_momentum"]"#
        ))
        .is_err());
        let futures_only = SAMPLE_TOML
            .replace(r#"market = "spot""#, r#"market = "futures""#)
            .replace(r#"strategies = ["grid"]"#, r#"strategies = ["grid", "trend_momentum"]"#)
            .replace(r#"markets = ["spot", "futures"]"#, r#"markets = ["futures"]"#);
        assert!(parse(&futures_only).is_ok());
    }
}
