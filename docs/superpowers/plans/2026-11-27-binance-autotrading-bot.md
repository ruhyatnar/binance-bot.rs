# Binance Autotrading Bot Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a Rust autotrading bot for Binance Spot and USDⓈ-M Futures supporting static + dynamic (trending) pairs and pluggable multi-strategy trading (`TrendMomentum`, `Grid`, `SmartDca`) in both `mock` (paper) and `live` modes.

**Architecture:** Reuse `vendors/barter-rs` unmodified as the core event-driven engine (`Engine`, `barter-data` live Binance streams, `MockExecution`, `ExecutionBuilder::add_live`, `RiskManager`, `TearSheetGenerator`) and `vendors/binance-connector-rust` (`binance-sdk`) for live Spot/Futures order execution and 24h market scanning. A root binary crate hosts custom modules (`config`, `market_data`, `scanner`, `strategy`, `risk`, `execution`, `supervisor`) without modifying any vendor code.

**Tech Stack:** Rust (edition 2024, resolver 3, rustc 1.100+), Tokio, `barter`, `barter-data`, `barter-execution`, `barter-instrument`, `barter-integration`, `binance-sdk` (`rustls-tls`, `spot`, `derivatives_trading_usds_futures`), `rust_decimal`, `serde`, `toml`, `dotenvy`, `tracing`, `anyhow`.

**Spec:** `docs/superpowers/specs/2026-11-27-binance-autotrading-bot-design.md`

## Global Constraints
- Never modify files inside `vendors/barter-rs/` or `vendors/binance-connector-rust/`.
- Use `binance-sdk` with `default-features = false, features = ["rustls-tls", "spot", "derivatives_trading_usds_futures"]` so TLS matches `barter-rs`.
- Never execute live exchange orders when `mode = "mock"` or when `BINANCE_API_KEY` / `BINANCE_API_SECRET` are missing/empty.
- Never force-close open positions when the dynamic scanner rotates out a pair during universe reload.
- Keep all code clean and modular under `src/`; no Web UI in this phase.

## Review Focus
1. **Live mode with missing credentials:** `BotConfig::load` with `mode = Live` and empty/unset API keys must return an `Err` before any network call. (Pinned in Task 1)
2. **Open-position retention on universe rotation:** `merge_universe` must keep any pair in `open_positions` even if it drops out of `trending` and is not in `static_pairs`. (Pinned in Task 3)
3. **Cold-start / degenerate market data:** Strategies must emit zero orders (no panic or divide-by-zero) when candles are empty, insufficient for EMA/RSI warmup, or price is `<= 0`. (Pinned in Task 2 & Task 4)
4. **Risk gate allows risk-reducing exits:** `BotRiskManager` must block new opening orders exceeding notional/exposure/position/drawdown limits while still allowing order cancellations and position-closing orders. (Pinned in Task 5)
5. **Testnet vs Production isolation & order mapping:** `BinanceExecutionConfig` with `testnet = true` must select testnet endpoints, and order side/type/status conversions between `barter_execution` and `binance-sdk` must handle all supported variants deterministically. (Pinned in Task 6)

---

### File Map
- `Cargo.toml` — Root crate manifest with path dependencies to `vendors/barter-rs/*` and `vendors/binance-connector-rust`.
- `config.example.toml` & `.env.example` — Ready-to-copy sample configuration and secrets template.
- `src/config.rs` — `BotConfig`, `TradingMode`, `ScannerConfig`, `RiskConfig`, `StrategyConfig`, `.env` loader & validation.
- `src/market_data.rs` — `Candle`, `CandleAggregator`, `BotInstrumentData` implementing `InstrumentDataState`.
- `src/scanner.rs` — `TickerSummary`, `select_trending_pairs`, `merge_universe`, `BinanceScanner` fetching 24h tickers & `exchangeInfo` to build `IndexedInstruments`.
- `src/strategy/mod.rs` — `BotStrategy` trait, `StrategyRouter` implementing `barter`'s strategy traits.
- `src/strategy/trend.rs` — `TrendMomentumStrategy` (EMA fast/slow + RSI).
- `src/strategy/grid.rs` — `GridStrategy` (symmetric spacing grid).
- `src/strategy/dca.rs` — `SmartDcaStrategy` (dip-buying DCA + take-profit).
- `src/risk.rs` — `BotRiskManager` implementing `barter::risk::RiskManager`.
- `src/execution/mod.rs` — Shared `BinanceExecutionConfig` and order/side/status conversion helpers.
- `src/execution/spot.rs` — `BinanceSpotClient` implementing `ExecutionClient` (`ExchangeId::BinanceSpot`).
- `src/execution/futures.rs` — `BinanceFuturesClient` implementing `ExecutionClient` (`ExchangeId::BinanceFuturesUsd`) + leverage/margin setup.
- `src/supervisor.rs` — `UniverseSupervisor` orchestrating `ExecutionBuilder` (`add_mock`/`add_live`), `barter-data` stream, `Engine`, and periodic graceful reload.
- `src/main.rs` — CLI entrypoint, `tracing` init, config load, Ctrl-C graceful shutdown & `TearSheetGenerator` report.

---

### Task 1: Project Scaffolding & Configuration

**Files:**
- Create: `Cargo.toml`, `config.example.toml`, `.env.example`, `src/lib.rs`, `src/config.rs`

**Interfaces:**
- Produces:
  - `pub enum TradingMode { Mock, Live }`
  - `pub enum MarketKind { Spot, Futures }`
  - `pub struct PairEntry { pub symbol: String, pub market: MarketKind, pub strategies: Vec<String> }`
  - `pub struct ScannerConfig { pub enabled: bool, pub interval_secs: u64, pub min_quote_volume_usdt: Decimal, pub min_abs_price_change_pct: Decimal, pub max_dynamic_pairs: usize, pub markets: Vec<MarketKind>, pub dynamic_strategies: Vec<String> }`
  - `pub struct RiskConfig { pub max_order_notional_usdt: Decimal, pub max_position_notional_usdt: Decimal, pub max_open_positions: usize, pub max_daily_drawdown_pct: Decimal, pub futures_leverage: u32, pub futures_isolated: bool }`
  - `pub struct BotConfig { pub mode: TradingMode, pub testnet: bool, pub api_key: Option<String>, pub api_secret: Option<String>, pub static_pairs: Vec<PairEntry>, pub scanner: ScannerConfig, pub risk: RiskConfig, pub candle_interval_secs: u64 }`
  - `impl BotConfig { pub fn from_toml_str(raw: &str, api_key: Option<String>, api_secret: Option<String>, testnet: bool) -> anyhow::Result<Self>; pub fn load(path: &std::path::Path) -> anyhow::Result<Self>; }`

- [ ] **Step 1: Create `Cargo.toml`, `config.example.toml`, `.env.example`, and `src/lib.rs`**
  - In `Cargo.toml`: `edition = "2024"`, `resolver = "3"`, path deps to `vendors/barter-rs/{barter, barter-data, barter-execution, barter-instrument, barter-integration}` and `binance-sdk = { path = "vendors/binance-connector-rust", default-features = false, features = ["rustls-tls", "spot", "derivatives_trading_usds_futures"] }`, plus `tokio`, `futures`, `serde`, `serde_json`, `toml`, `rust_decimal`, `rust_decimal_macros`, `chrono`, `tracing`, `tracing-subscriber`, `anyhow`, `dotenvy`, `smol_str`.
  - Export `pub mod config;` in `src/lib.rs`.

- [ ] **Step 2: Write failing unit tests in `src/config.rs`**
  - `test_mock_config_loads_without_api_keys`: parses valid TOML with `mode = "mock"` and `api_key = None, api_secret = None` → `Ok`.
  - `test_live_config_rejects_missing_credentials`: parses valid TOML with `mode = "live"` and `api_key = None` or `Some("")` → `Err`.
  - `test_example_config_file_parses`: loads `config.example.toml` in `mock` mode → `Ok`.

- [ ] **Step 3: Run test to verify failure**
  - Run: `cargo test config::tests`
  - Expected: FAIL (unimplemented).

- [ ] **Step 4: Implement `BotConfig::from_toml_str` and `BotConfig::load` in `src/config.rs`**
  - Use `dotenvy::dotenv().ok()`, read `BINANCE_API_KEY`, `BINANCE_API_SECRET`, `BINANCE_TESTNET`, validate non-empty credentials when `mode == TradingMode::Live`.

- [ ] **Step 5: Run tests to verify pass**
  - Run: `cargo test config::tests`
  - Expected: PASS (3 passed).

---

### Task 2: Market Data & OHLCV Candle Aggregator

**Files:**
- Create: `src/market_data.rs`
- Modify: `src/lib.rs` (export `pub mod market_data;`)

**Interfaces:**
- Produces:
  - `pub struct Candle { pub open_time: DateTime<Utc>, pub open: Decimal, pub high: Decimal, pub low: Decimal, pub close: Decimal, pub volume: Decimal }`
  - `pub struct CandleAggregator` with:
    - `pub fn new(interval_secs: u64, max_candles: usize) -> Self`
    - `pub fn update(&mut self, ts: DateTime<Utc>, price: Decimal, amount: Decimal)`
    - `pub fn candles(&self) -> &VecDeque<Candle>`
    - `pub fn last_price(&self) -> Option<Decimal>`
    - `pub fn ema(&self, period: usize) -> Option<Decimal>`
    - `pub fn rsi(&self, period: usize) -> Option<Decimal>`
  - `pub struct BotInstrumentData` wrapping `DefaultInstrumentMarketData` + `CandleAggregator`, implementing `barter::engine::state::instrument::data::InstrumentDataState` and `MarketDataState` (`price()`).

- [ ] **Step 1: Write failing unit tests in `src/market_data.rs`**
  - `test_candle_aggregator_buckets_by_interval`: 3 trades in minute 0 and 1 trade in minute 1 produce 2 candles with accurate OHLCV.
  - `test_candle_aggregator_ignores_non_positive_price`: trade with `price <= 0` does not corrupt candles or `last_price()`.
  - `test_ema_and_rsi_return_none_before_warmup_and_valid_after`: verifies `None` with insufficient candles and valid bounded values (`0 <= rsi <= 100`) after warmup.

- [ ] **Step 2: Run test to verify failure**
  - Run: `cargo test market_data::tests`
  - Expected: FAIL.

- [ ] **Step 3: Implement `CandleAggregator` and `BotInstrumentData` in `src/market_data.rs`**
  - Bucket timestamp via `ts.timestamp() - (ts.timestamp() % interval_secs as i64)`.
  - Cap history to `max_candles` (default 200).
  - Delegate `InstrumentDataState::process` to `DefaultInstrumentMarketData` and also feed `DataKind::Trade(trade)` into `CandleAggregator`.

- [ ] **Step 4: Run tests to verify pass**
  - Run: `cargo test market_data::tests`
  - Expected: PASS.

---

### Task 3: Dynamic Trending Pair Scanner & Universe Builder

**Files:**
- Create: `src/scanner.rs`
- Modify: `src/lib.rs` (export `pub mod scanner;`)

**Interfaces:**
- Consumes: `BotConfig`, `ScannerConfig`, `PairEntry`, `MarketKind` from `src/config.rs`.
- Produces:
  - `pub struct TickerSummary { pub symbol: String, pub market: MarketKind, pub quote_volume_usdt: Decimal, pub price_change_pct: Decimal }`
  - `pub fn select_trending_pairs(tickers: &[TickerSummary], cfg: &ScannerConfig) -> Vec<PairEntry>`
  - `pub fn merge_universe(static_pairs: &[PairEntry], open_position_pairs: &[PairEntry], trending_pairs: &[PairEntry]) -> Vec<PairEntry>`
  - `pub struct BinanceScanner` with:
    - `pub fn new(testnet: bool) -> anyhow::Result<Self>`
    - `pub async fn scan_universe(&self, cfg: &BotConfig, open_positions: &[PairEntry]) -> anyhow::Result<Vec<PairEntry>>`
    - `pub async fn build_indexed_instruments(&self, universe: &[PairEntry]) -> anyhow::Result<IndexedInstruments>`

- [ ] **Step 1: Write failing unit tests in `src/scanner.rs`**
  - `test_select_trending_pairs_filters_and_ranks`: filters only `*USDT` pairs meeting `min_quote_volume_usdt` and `|price_change_pct| >= min_abs_price_change_pct`, sorts descending by `|price_change_pct| * quote_volume_usdt` (or momentum score), and truncates to `max_dynamic_pairs`.
  - `test_merge_universe_preserves_open_positions_and_deduplicates`: verifies `open_position_pairs` not in `static_pairs` or `trending_pairs` are retained, and duplicate `(symbol, market)` entries merge their strategy lists without duplicates.

- [ ] **Step 2: Run test to verify failure**
  - Run: `cargo test scanner::tests`
  - Expected: FAIL.

- [ ] **Step 3: Implement `select_trending_pairs`, `merge_universe`, and `BinanceScanner` in `src/scanner.rs`**
  - Use `binance_sdk::spot::SpotRestApi::ticker24hr` / `exchange_info` and `binance_sdk::derivatives_trading_usds_futures::DerivativesTradingUsdsFuturesRestApi::ticker24hr_price_change_statistics` / `exchange_information` (using testnet or production endpoint per `testnet` flag).
  - Map Spot pairs to `ExchangeId::BinanceSpot` (`InstrumentKind::Spot`) and Futures pairs to `ExchangeId::BinanceFuturesUsd` (`InstrumentKind::Perpetual`).

- [ ] **Step 4: Run tests to verify pass**
  - Run: `cargo test scanner::tests`
  - Expected: PASS.

---

### Task 4: Pluggable Multi-Strategy Router & Built-in Strategies

**Files:**
- Create: `src/strategy/mod.rs`, `src/strategy/trend.rs`, `src/strategy/grid.rs`, `src/strategy/dca.rs`
- Modify: `src/lib.rs` (export `pub mod strategy;`)

**Interfaces:**
- Consumes: `BotInstrumentData` from `src/market_data.rs`, `PairEntry` from `src/config.rs`.
- Produces:
  - `pub struct SignalOrder { pub side: Side, pub price: Decimal, pub quantity: Decimal, pub kind: OrderKind, pub strategy_id: StrategyId }`
  - `pub trait BotStrategy: Send + Sync + Debug { fn id(&self) -> StrategyId; fn evaluate(&self, instrument: &InstrumentState<BotInstrumentData>) -> Vec<SignalOrder>; }`
  - `pub struct TrendMomentumStrategy` (EMA fast=9, slow=21, RSI=14; buy when EMA fast > slow & RSI < 70; sell/short when EMA fast < slow & RSI > 30).
  - `pub struct GridStrategy` (places buy/sell limit levels around anchor price with configurable `grid_spacing_pct` and `levels`).
  - `pub struct SmartDcaStrategy` (buys Spot dips at `-step_pct` below avg entry, takes profit at `+take_profit_pct`).
  - `pub struct StrategyRouter` implementing `barter::strategy::algo::AlgoStrategy`, `ClosePositionsStrategy`, `OnDisconnectStrategy`, `OnTradingDisabled` over `EngineState<DefaultGlobalData, BotInstrumentData>`.

- [ ] **Step 1: Write failing unit tests across `src/strategy/{trend,grid,dca,mod}.rs`**
  - `test_trend_momentum_empty_candles_returns_no_orders` (Review Focus #3).
  - `test_trend_momentum_bullish_crossover_emits_buy`.
  - `test_grid_emits_buy_and_sell_levels_around_price`.
  - `test_smart_dca_buys_on_dip_and_sells_on_tp`.
  - `test_router_dispatches_only_assigned_strategies_per_pair`.

- [ ] **Step 2: Run test to verify failure**
  - Run: `cargo test strategy::`
  - Expected: FAIL.

- [ ] **Step 3: Implement `TrendMomentumStrategy`, `GridStrategy`, `SmartDcaStrategy`, and `StrategyRouter`**
  - Ensure all strategies guard against empty candles, `price <= 0`, and already-open orders/positions to avoid order spam.
  - Convert `SignalOrder` into `OrderRequestOpen<ExchangeIndex, InstrumentIndex>` inside `StrategyRouter::generate_algo_orders`.

- [ ] **Step 4: Run tests to verify pass**
  - Run: `cargo test strategy::`
  - Expected: PASS.

---

### Task 5: Risk Manager

**Files:**
- Create: `src/risk.rs`
- Modify: `src/lib.rs` (export `pub mod risk;`)

**Interfaces:**
- Consumes: `RiskConfig` from `src/config.rs`, `BotInstrumentData` from `src/market_data.rs`.
- Produces:
  - `pub struct BotRiskManager` implementing `barter::risk::RiskManager` for `EngineState<DefaultGlobalData, BotInstrumentData>`.

- [ ] **Step 1: Write failing unit tests in `src/risk.rs`**
  - `test_rejects_order_exceeding_max_notional`.
  - `test_rejects_new_position_when_max_open_positions_reached`.
  - `test_allows_cancels_and_position_closing_orders_even_when_limits_hit` (Review Focus #4).

- [ ] **Step 2: Run test to verify failure**
  - Run: `cargo test risk::tests`
  - Expected: FAIL.

- [ ] **Step 3: Implement `BotRiskManager` in `src/risk.rs`**
  - Always approve `cancels`.
  - For each `OrderRequestOpen`: if it reduces an existing opposite-side position, approve; otherwise check `order_notional <= max_order_notional_usdt`, `projected_position_notional <= max_position_notional_usdt`, and `open_positions < max_open_positions`.

- [ ] **Step 4: Run tests to verify pass**
  - Run: `cargo test risk::tests`
  - Expected: PASS.

---

### Task 6: Live Binance Spot & USDⓈ-M Futures Execution Clients

**Files:**
- Create: `src/execution/mod.rs`, `src/execution/spot.rs`, `src/execution/futures.rs`
- Modify: `src/lib.rs` (export `pub mod execution;`)

**Interfaces:**
- Consumes: `binance_sdk`, `barter_execution::client::ExecutionClient`, `RiskConfig`.
- Produces:
  - `pub struct BinanceExecutionConfig { pub api_key: String, pub api_secret: String, pub testnet: bool, pub futures_leverage: u32, pub futures_isolated: bool }`
  - `pub struct BinanceSpotClient` implementing `ExecutionClient` (`const EXCHANGE = ExchangeId::BinanceSpot`).
  - `pub struct BinanceFuturesClient` implementing `ExecutionClient` (`const EXCHANGE = ExchangeId::BinanceFuturesUsd`), plus `pub async fn configure_instrument_leverage(&self, symbol: &str) -> anyhow::Result<()>`.

- [ ] **Step 1: Write failing unit tests in `src/execution/mod.rs`**
  - `test_testnet_flag_selects_testnet_mode` (Review Focus #5).
  - `test_side_and_order_kind_conversions_spot_and_futures`.

- [ ] **Step 2: Run test to verify failure**
  - Run: `cargo test execution::tests`
  - Expected: FAIL.

- [ ] **Step 3: Implement `BinanceSpotClient` and `BinanceFuturesClient`**
  - Wire REST methods (`account_snapshot`, `open_order`, `cancel_order`, `fetch_balances`, `fetch_open_orders`, `fetch_trades`) to `SpotRestApi` and `DerivativesTradingUsdsFuturesRestApi` (`testnet` vs `production`).
  - Implement `account_stream` using a polling/WS bridge channel emitting `UnindexedAccountEvent` updates cleanly (with graceful cancellation).

- [ ] **Step 4: Run tests and `cargo check`**
  - Run: `cargo test execution::`
  - Expected: PASS.

---

### Task 7: Engine Wiring, Universe Supervisor & End-to-End Verification

**Files:**
- Create: `src/supervisor.rs`, `src/main.rs`
- Modify: `src/lib.rs` (export `pub mod supervisor;`)

**Interfaces:**
- Consumes: All modules (`config`, `market_data`, `scanner`, `strategy`, `risk`, `execution`).
- Produces:
  - `pub struct UniverseSupervisor` with `pub async fn run(config: BotConfig) -> anyhow::Result<()>`
  - Binary entrypoint `src/main.rs` (`--config <path>`, default `config.toml`).

- [ ] **Step 1: Implement `src/supervisor.rs` and `src/main.rs`**
  - Build initial universe (`static_pairs` + optional scanner).
  - In a loop until Ctrl-C:
    - Build `IndexedInstruments` + `init_indexed_multi_exchange_market_stream(&instruments, &[SubKind::PublicTrades, SubKind::OrderBooksL1])`.
    - Configure `ExecutionBuilder`: `add_mock` when `TradingMode::Mock`, or `add_live::<BinanceSpotClient>` / `add_live::<BinanceFuturesClient>` when `TradingMode::Live` (initializing Futures leverage first).
    - Run `barter::engine::Engine` with `StrategyRouter` and `BotRiskManager`.
    - On scanner interval tick: fetch new universe (preserving any open positions from engine state); if unchanged, keep running; if changed, gracefully shut down the session (without closing open positions) and restart with updated universe.
    - On Ctrl-C: gracefully shut down and print `TearSheetGenerator` trading summary.

- [ ] **Step 2: Run full build & unit test suite**
  - Run: `cargo test`
  - Expected: All unit tests PASS with 0 errors.

- [ ] **Step 3: Run mock-mode smoke test**
  - Run: `timeout 15s cargo run -- --config config.example.toml` (or verify startup + live market stream connection + clean shutdown logs in `mock` mode).
  - Expected: Connects to Binance public WS via `barter-data`, logs incoming trades/candles, shuts down cleanly without panics.
