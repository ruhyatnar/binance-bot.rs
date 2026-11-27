# SQLite Order/Trade History, Risk State Persistence & Orphan Management Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement Binance-canonical SQLite order & trade history persistence (`src/storage/`), sticky daily drawdown risk state persistence (`src/risk.rs`), and Option A startup/reload orphan management (`src/execution/`, `src/supervisor.rs`).

**Architecture:** A dedicated single-thread `rusqlite` (bundled, WAL mode) actor (`HistoryStore`) captures canonical Binance Spot & USDⓈ-M Futures orders/trades at the execution boundary (`BinanceSpotClient` / `BinanceFuturesClient`) without blocking the `barter` Engine hot path, persists sticky UTC daily drawdown state in `BotRiskManager`, and drives a deterministic 6-step multi-market startup reconciliation in `UniverseSupervisor`.

**Tech Stack:** Rust (edition 2024, resolver 3), `rusqlite = { version = "0.32", features = ["bundled"] }`, `serde_json = "1.0"`, `rust_decimal`, `chrono`, `tokio`, `binance-sdk` (vendored), `barter-rs` (vendored).

**Spec:** `docs/superpowers/specs/2026-11-28-sqlite-history-orphan-risk-design.md`

## Global Constraints

- Single binary Rust (`edition = "2024"`, `resolver = "3"`), zero external DB daemon.
- Never modify files under `vendors/barter-rs` or `vendors/binance-connector-rust`.
- New Cargo dependencies limited to `rusqlite = { version = "0.32", features = ["bundled"] }` (or latest compatible) and `serde_json = "1.0"`.
- Store all financial quantities/prices/fees/PnL as exact decimal `TEXT` (never `REAL`); store all timestamps as `INTEGER` epoch milliseconds (`*_ms`).
- Isolate `testnet = 1` vs `testnet = 0` in every table Primary Key and query.
- Keep `[storage]` optional (`#[serde(default)]`) in `BotConfig` while preserving `#[serde(deny_unknown_fields)]`.
- Add `/data/`, `*.sqlite`, `*.sqlite-wal`, `*.sqlite-shm` to `.gitignore`.
- Never downgrade terminal order statuses (`FILLED`, `CANCELED`, `EXPIRED`, `EXPIRED_IN_MATCH`, `REJECTED`) back to active statuses (`NEW`, `PARTIALLY_FILLED`, `PENDING_CANCEL`).
- Never cancel manual orders (`origin != 'bot'`) during startup orphan cleanup, reload, or Ctrl-C shutdown; never adopt pre-existing manual Spot coin balances as bot positions.
- Never enable `AuditMode::Enabled` for market-tick persistence; never block the `barter` Engine hot path with synchronous SQLite disk I/O.

## Review Focus

1. **Stale REST vs newer WS race & duplicate trades:** A late REST `NEW`/`PARTIALLY_FILLED` snapshot with `origin = 'unknown'` arrives after a WS `FILLED`/`CANCELED` update with `origin = 'bot'` — status, `executed_qty`, `origin`, and `strategy_id` must NOT regress; duplicate `trade_id` inserts stay idempotent. *(Pinned in Task 2)*
2. **Bidirectional `trades` ↔ `orders` enrichment:** A REST `myTrades`/`userTrades` row arrives without `client_order_id` either *after* or *before* its parent `orders` row — `client_order_id`, `strategy_id`, and `origin` must be populated in both arrival orders without overwriting existing `origin = 'bot'`. *(Pinned in Task 2)*
3. **Spot manual coins & partial manual sell during downtime:** Pre-existing manual Spot coins (no bot trades) must never be adopted; if the user manually sold part of a bot Spot position while offline (`wallet_total < reconstructed_qty`), clamp to `wallet_total`, log `position_discrepancy`/`clamped`, and treat sub-`min_notional` dust as flat. *(Pinned in Task 3)*
4. **Sticky daily drawdown latch across equity rebounds, restarts, and UTC rollover:** Once `drawdown_pct >= max_daily_drawdown_pct` (or `equity <= 0`), `drawdown_breached = true` stays latched for the rest of the UTC day even if unrealized equity rebounds or a fresh `BotRiskManager` is constructed from SQLite, and resets on the next UTC date. *(Pinned in Task 4)*
5. **Manual order isolation vs standalone test clients (`store: None`):** When `store.is_some()`, manual open orders (no bot CID prefix, not in SQLite as `bot`) are stored in SQLite + logged in `orphan_events(manual_order_observed, ignored)` and excluded from `EngineState.orders` so shutdown never cancels them; when `store.is_none()` (e.g. `tests/testnet_e2e.rs`), existing `fetch_open_orders` behavior stays unchanged. *(Pinned in Task 5)*

## File Structure

- Create `src/storage/models.rs`: Canonical Binance order/trade/risk/orphan/cursor records, `OrderOrigin`, `HistoryFilter`, and `is_terminal_order_status`.
- Create `src/storage/schema.rs`: SQLite PRAGMA setup and versioned DDL migrations (`schema_migrations`, `orders`, `trades`, `daily_risk_state`, `orphan_events`, `sync_cursors`).
- Create `src/storage/mod.rs`: `HistoryStore` cloneable handle backed by a single dedicated `std::thread` running `rusqlite::Connection`, monotonic upsert & bidirectional enrichment SQL, ordered async queries/flush, and `:memory:` unit tests.
- Create `src/storage/reconcile.rs`: Pure `OrderOrigin` classification, Spot bot position reconstruction from `TradeRecord`, wallet clamping/dust filtering, orphan order classification, and adopted strategy resolution.
- Modify `Cargo.toml`, `.gitignore`, `config.example.toml`, `src/lib.rs`: Add dependencies, SQLite gitignore patterns, optional `[storage]` example, and export `pub mod storage;`.
- Modify `src/config.rs`: Add `StorageConfig` with validation (`db_path` non-empty when enabled, `startup_backfill_days` in `1..=90`).
- Modify `src/risk.rs`: Upgrade `BotRiskManager` to `with_storage` and sticky `(NaiveDate, Decimal, bool)` daily drawdown latch backed by `daily_risk_state`.
- Modify `src/execution/mod.rs`, `src/execution/spot.rs`, `src/execution/futures.rs`: Add `store`/`session_id` to `BinanceExecutionConfig`, record orders/trades at WS & REST boundaries, isolate manual orders when `store.is_some()`, and add unfiltered open-order, paginated history, Spot balance, and single-order cancel helpers.
- Modify `src/supervisor.rs`, `tests/testnet_e2e.rs`: Update `BotConfig`/`BinanceExecutionConfig` struct literals, wire multi-market probing + 6-step startup orphan reconciliation + reload check + shutdown `flush().await`.

---

### Task 1: `StorageConfig`, Dependencies (`rusqlite`, `serde_json`), and `.gitignore`

**Files:**
- Modify: `Cargo.toml:7-34`
- Modify: `.gitignore:1-8`
- Modify: `config.example.toml:1-40`
- Modify: `src/config.rs:74-135,235-290`
- Modify: `src/supervisor.rs:460-495` (add `storage: Default::default()` to test `BotConfig` literal)
- Modify: `tests/testnet_e2e.rs:41-74,322-355` (add `storage: Default::default()` to test `BotConfig` literals)

**Interfaces:**
- Consumes: `BotConfig` (`src/config.rs`)
- Produces:
  - `pub struct StorageConfig { pub enabled: bool, pub db_path: String, pub startup_backfill_days: u32 }` in `src/config.rs` with `#[serde(default, deny_unknown_fields)]` and `Default` (`enabled: true`, `db_path: "data/binance_bot.sqlite".into()`, `startup_backfill_days: 7`)
  - `pub storage: StorageConfig` (`#[serde(default)]`) field on `BotConfig`

- [ ] **Step 1: Write the failing test in `src/config.rs`**

Add `test_storage_config_defaults_and_validation` inside `mod tests` in `src/config.rs`:

```rust
#[test]
fn test_storage_config_defaults_and_validation() {
    let parsed = BotConfig::from_toml_str(
        SAMPLE_TOML,
        Some("k".into()),
        Some("s".into()),
        None,
        None,
        true,
    )
    .expect("SAMPLE_TOML without [storage] should use defaults");
    assert!(parsed.storage.enabled);
    assert_eq!(parsed.storage.db_path, "data/binance_bot.sqlite");
    assert_eq!(parsed.storage.startup_backfill_days, 7);

    let custom = format!(
        "{SAMPLE_TOML}\n[storage]\nenabled = true\ndb_path = \"data/custom.sqlite\"\nstartup_backfill_days = 14\n"
    );
    let custom_cfg = BotConfig::from_toml_str(&custom, Some("k".into()), Some("s".into()), None, None, true)
        .expect("custom [storage] should parse");
    assert_eq!(custom_cfg.storage.db_path, "data/custom.sqlite");
    assert_eq!(custom_cfg.storage.startup_backfill_days, 14);

    let empty_path = format!("{SAMPLE_TOML}\n[storage]\nenabled = true\ndb_path = \"   \"\n");
    assert!(BotConfig::from_toml_str(&empty_path, Some("k".into()), Some("s".into()), None, None, true).is_err());

    let zero_days = format!("{SAMPLE_TOML}\n[storage]\nstartup_backfill_days = 0\n");
    assert!(BotConfig::from_toml_str(&zero_days, Some("k".into()), Some("s".into()), None, None, true).is_err());

    let too_many_days = format!("{SAMPLE_TOML}\n[storage]\nstartup_backfill_days = 91\n");
    assert!(BotConfig::from_toml_str(&too_many_days, Some("k".into()), Some("s".into()), None, None, true).is_err());

    let disabled_empty = format!("{SAMPLE_TOML}\n[storage]\nenabled = false\ndb_path = \"\"\n");
    assert!(BotConfig::from_toml_str(&disabled_empty, Some("k".into()), Some("s".into()), None, None, true).is_ok());

    let unknown_field = format!("{SAMPLE_TOML}\n[storage]\nunknown_opt = 1\n");
    assert!(BotConfig::from_toml_str(&unknown_field, Some("k".into()), Some("s".into()), None, None, true).is_err());
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test --lib config::tests::test_storage_config_defaults_and_validation`
Expected: FAIL (`no field 'storage' on type 'BotConfig'`).

- [ ] **Step 3: Add dependencies, `.gitignore` rules, `StorageConfig`, and update test literals**

- In `Cargo.toml`, add `rusqlite = { version = "0.32", features = ["bundled"] }` and `serde_json = "1.0"`.
- In `.gitignore`, append `/data/`, `*.sqlite`, `*.sqlite-wal`, `*.sqlite-shm`.
- In `src/config.rs`, define `StorageConfig` (`#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]`, `#[serde(default, deny_unknown_fields)]`), implement `Default`, add `#[serde(default)] pub storage: StorageConfig` to `BotConfig` (include it in `Debug`), and validate in `BotConfig::from_toml_str_with_futures`: if `cfg.storage.enabled && cfg.storage.db_path.trim().is_empty()` or `!(1..=90).contains(&cfg.storage.startup_backfill_days)` then bail.
- In `config.example.toml`, add a commented or default `[storage]` section showing `enabled = true`, `db_path = "data/binance_bot.sqlite"`, `startup_backfill_days = 7`.
- Add `storage: Default::default()` to existing `BotConfig` struct literals in `src/supervisor.rs` and `tests/testnet_e2e.rs`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test --lib config::tests && cargo check --tests`
Expected: PASS (all config tests pass and test targets compile).

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock .gitignore config.example.toml src/config.rs src/supervisor.rs tests/testnet_e2e.rs
git commit -m "feat(config): add StorageConfig, rusqlite/serde_json deps, and sqlite gitignore"
```

---

### Task 2: SQLite Schema, Models, & `HistoryStore` Single-Thread Actor (`src/storage/`)

**Files:**
- Create: `src/storage/models.rs`
- Create: `src/storage/schema.rs`
- Create: `src/storage/mod.rs`
- Modify: `src/lib.rs:1-9` (add `pub mod storage;`)

**Interfaces:**
- Consumes: `MarketKind` (`crate::config::MarketKind`), `rusqlite`, `rust_decimal::Decimal`, `chrono::{NaiveDate, Utc}`
- Produces:
  - In `src/storage/models.rs`:
    - `#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)] pub enum OrderOrigin { Bot, Manual, Unknown }` with `as_str(&self) -> &'static str` and `from_str_lossy(s: &str) -> Self`.
    - `pub fn is_terminal_order_status(status: &str) -> bool` (returns `true` for `"FILLED" | "CANCELED" | "EXPIRED" | "EXPIRED_IN_MATCH" | "REJECTED"`).
    - `pub struct OrderRecord` (all columns from Spec Section 5.2 `orders` table: `market: MarketKind`, `testnet: bool`, `symbol: String`, `order_id: i64`, `client_order_id: String`, `orig_client_order_id: Option<String>`, `order_list_id: Option<i64>`, `side: String`, `position_side: Option<String>`, `order_type: String`, `orig_type: Option<String>`, `time_in_force: Option<String>`, `status: String`, `price: Decimal`, `avg_price: Option<Decimal>`, `stop_price: Option<Decimal>`, `orig_qty: Decimal`, `executed_qty: Decimal`, `cum_quote_qty: Option<Decimal>`, `orig_quote_order_qty: Option<Decimal>`, `reduce_only: Option<bool>`, `close_position: Option<bool>`, `is_working: Option<bool>`, `working_time_ms: Option<i64>`, `working_type: Option<String>`, `price_protect: Option<bool>`, `self_trade_prevention_mode: Option<String>`, `good_till_date_ms: Option<i64>`, `reject_reason: Option<String>`, `expiry_reason: Option<String>`, `time_ms: i64`, `update_time_ms: i64`, `strategy_id: String`, `origin: OrderOrigin`, `session_id: Option<String>`, `source: String`, `raw_json: Option<String>`).
    - `pub struct TradeRecord` (all columns from Spec Section 5.2 `trades` table: `market: MarketKind`, `testnet: bool`, `symbol: String`, `trade_id: i64`, `order_id: i64`, `order_list_id: Option<i64>`, `client_order_id: Option<String>`, `side: String`, `position_side: Option<String>`, `price: Decimal`, `qty: Decimal`, `quote_qty: Decimal`, `commission: Decimal`, `commission_asset: Option<String>`, `commission_quote_usdt: Option<Decimal>`, `realized_pnl: Option<Decimal>`, `is_buyer: Option<bool>`, `is_maker: Option<bool>`, `is_best_match: Option<bool>`, `time_ms: i64`, `strategy_id: String`, `origin: OrderOrigin`, `session_id: Option<String>`, `source: String`, `raw_json: Option<String>`).
    - `pub struct DailyRiskStateRecord { pub date_utc: NaiveDate, pub testnet: bool, pub peak_equity_usdt: Decimal, pub last_equity_usdt: Decimal, pub drawdown_breached: bool, pub updated_at_ms: i64 }`
    - `pub struct OrphanEventRecord { pub detected_at_ms: i64, pub session_id: String, pub market: MarketKind, pub testnet: bool, pub symbol: String, pub kind: String, pub order_id: Option<i64>, pub client_order_id: Option<String>, pub side: Option<String>, pub qty: Option<Decimal>, pub price: Option<Decimal>, pub reason: String, pub action: String, pub detail: Option<String> }`
    - `pub struct SyncCursorRecord { pub market: MarketKind, pub testnet: bool, pub symbol: String, pub stream_kind: String, pub last_id: Option<i64>, pub last_time_ms: i64, pub updated_at_ms: i64 }`
    - `#[derive(Debug, Clone, Default)] pub struct HistoryFilter { pub market: Option<MarketKind>, pub symbol: Option<String>, pub strategy_id: Option<String>, pub origin: Option<OrderOrigin>, pub limit: usize }`
  - In `src/storage/schema.rs`:
    - `pub fn run_migrations(conn: &rusqlite::Connection) -> anyhow::Result<()>` executing the 4 PRAGMAs (`journal_mode = WAL`, `synchronous = NORMAL`, `foreign_keys = ON`, `busy_timeout = 5000`) and idempotent v1 DDL for `schema_migrations`, `orders`, `trades`, `daily_risk_state`, `orphan_events`, `sync_cursors` + all indexes from Spec Section 5.2.
  - In `src/storage/mod.rs`:
    - `#[derive(Clone, Debug)] pub struct HistoryStore`
    - Constructors: `open(path: impl AsRef<Path>) -> anyhow::Result<Self>`, `open_in_memory() -> anyhow::Result<Self>`, `disabled() -> Self`, `is_enabled(&self) -> bool`
    - Fire-and-forget writers: `record_order(&self, order: OrderRecord)`, `record_trade(&self, trade: TradeRecord)`, `record_orphan_event(&self, event: OrphanEventRecord)`, `upsert_daily_risk_state(&self, state: DailyRiskStateRecord)`, `upsert_sync_cursor(&self, cursor: SyncCursorRecord)`
    - Ordered async readers & barrier: `flush(&self) -> anyhow::Result<()>`, `load_daily_risk_state(&self, date_utc: NaiveDate, testnet: bool) -> anyhow::Result<Option<DailyRiskStateRecord>>`, `list_orders(&self, testnet: bool, filter: HistoryFilter) -> anyhow::Result<Vec<OrderRecord>>`, `list_trades(&self, testnet: bool, filter: HistoryFilter) -> anyhow::Result<Vec<TradeRecord>>`, `list_orphan_events(&self, testnet: bool, limit: usize) -> anyhow::Result<Vec<OrphanEventRecord>>`, `list_non_terminal_order_symbols(&self, testnet: bool) -> anyhow::Result<Vec<(MarketKind, String)>>`, `list_spot_bot_trades(&self, testnet: bool) -> anyhow::Result<Vec<TradeRecord>>`, `latest_bot_strategy_for_symbol(&self, market: MarketKind, testnet: bool, symbol: &str) -> anyhow::Result<Option<String>>`, `is_known_bot_order(&self, market: MarketKind, testnet: bool, symbol: &str, order_id: i64, client_order_id: Option<&str>) -> anyhow::Result<bool>`, `get_sync_cursor(&self, market: MarketKind, testnet: bool, symbol: &str, stream_kind: &str) -> anyhow::Result<Option<SyncCursorRecord>>`

- [ ] **Step 1: Write the failing unit tests in `src/storage/mod.rs`**

Add module declarations (`pub mod models; pub mod schema;`) and `#[cfg(test)] mod tests` with 5 tests covering Spec Section 9 and Review Focus #1 & #2:
- `test_migrations_idempotent_and_pragmas_set`: runs `run_migrations` twice on an in-memory `Connection` and verifies `schema_migrations` version 1 exists once and `foreign_keys = 1`.
- `test_order_upsert_monotonic_prevents_terminal_regression_and_preserves_bot_origin`: records a WS `FILLED` order (`order_id = 100`, `executed_qty = 0.5`, `origin = Bot`, `strategy_id = "grid"`, `update_time_ms = 2000`), then records a stale REST `PARTIALLY_FILLED` snapshot (`order_id = 100`, `executed_qty = 0.2`, `origin = Unknown`, `strategy_id = "unknown"`, `update_time_ms = 2500` or `1500`); asserts `list_orders` returns `status == "FILLED"`, `executed_qty == dec!(0.5)`, `origin == OrderOrigin::Bot`, `strategy_id == "grid"`.
- `test_trade_dedup_and_bidirectional_order_enrichment`:
  1. Order-first: record order `101` (`origin = Bot`, `strategy_id = "smart_dca"`, `cid = "dca_1"`), then record trade `501` for `order_id = 101` with `client_order_id = None, origin = Unknown, strategy_id = "unknown"`; record duplicate trade `501` again -> `list_trades` has 1 row with `client_order_id == Some("dca_1")`, `origin == OrderOrigin::Bot`, `strategy_id == "smart_dca"`.
  2. Trade-first: record trade `502` for `order_id = 102` with `origin = Unknown`, then record order `102` (`origin = Bot`, `strategy_id = "grid"`, `cid = "grid_2"`) -> `list_trades` row `502` is back-enriched to `client_order_id == Some("grid_2")`, `origin == OrderOrigin::Bot`, `strategy_id == "grid"`.
- `test_testnet_mainnet_isolation_across_tables`: inserts same `(Spot, "BTCUSDT", order_id = 1)` and `(Spot, "BTCUSDT", trade_id = 1)` under `testnet = true` and `testnet = false`, verifies `list_orders(true, ...)` and `list_trades(false, ...)` return only their respective environment records.
- `test_daily_risk_state_orphan_events_and_sync_cursors_roundtrip`: verifies round-trip of `upsert_daily_risk_state`/`load_daily_risk_state`, `record_orphan_event`/`list_orphan_events`, `upsert_sync_cursor`/`get_sync_cursor`, `list_non_terminal_order_symbols`, `latest_bot_strategy_for_symbol`, and `is_known_bot_order`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test --lib storage::tests`
Expected: FAIL (`crate::storage` not yet implemented).

- [ ] **Step 3: Implement `src/storage/models.rs`, `src/storage/schema.rs`, `src/storage/mod.rs`, and export `pub mod storage;` in `src/lib.rs`**

Key implementation rules for `src/storage/mod.rs`:
- Single `std::thread::Builder::new().name("sqlite-history".into()).spawn(...)` reading from `std::sync::mpsc::Receiver<StoreCommand>` (or `tokio::sync::mpsc::unbounded_channel()` drained via `blocking_recv()`).
- Order monotonic `ON CONFLICT (market, testnet, symbol, order_id) DO UPDATE` SQL:
  - Terminal statuses: `('FILLED', 'CANCELED', 'EXPIRED', 'EXPIRED_IN_MATCH', 'REJECTED')`.
  - Advance status/execution fields only when incoming is terminal while existing is non-terminal, OR both have the same terminality and `excluded.update_time_ms >= orders.update_time_ms`.
  - Preserve `origin = 'bot'` over `'manual'`/`'unknown'`, preserve non-`"unknown"` `strategy_id`, and preserve non-empty `client_order_id`.
- Bidirectional trade enrichment inside the same transaction as `record_trade` / `record_order`:
  - On `record_trade`: if `client_order_id` is `None` or `origin == Unknown`, `SELECT client_order_id, strategy_id, origin FROM orders WHERE market = ?1 AND testnet = ?2 AND symbol = ?3 AND order_id = ?4` and populate before `INSERT ... ON CONFLICT DO UPDATE`.
  - On `record_order`: if incoming/resulting order is `Bot` or `Manual` (or has non-empty `client_order_id`), run `UPDATE trades SET client_order_id = COALESCE(NULLIF(client_order_id, ''), ?5), strategy_id = CASE WHEN strategy_id = 'unknown' THEN ?6 ELSE strategy_id END, origin = CASE WHEN origin = 'unknown' THEN ?7 ELSE origin END WHERE market = ?1 AND testnet = ?2 AND symbol = ?3 AND order_id = ?4 AND origin = 'unknown'`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test --lib storage::tests`
Expected: PASS (all 5 storage tests pass).

- [ ] **Step 5: Commit**

```bash
git add src/lib.rs src/storage/models.rs src/storage/schema.rs src/storage/mod.rs
git commit -m "feat(storage): add SQLite canonical Binance history store and schema migrations"
```

---

### Task 3: Pure Spot Position Reconstruction & Orphan Decision Logic (`src/storage/reconcile.rs`)

**Files:**
- Create: `src/storage/reconcile.rs`
- Modify: `src/storage/mod.rs` (add `pub mod reconcile;`)

**Interfaces:**
- Consumes: `OrderOrigin`, `OrderRecord`, `TradeRecord` (`crate::storage::models`), `MarketKind`, `PairEntry`, `KNOWN_STRATEGIES` (`crate::config`), `SymbolFilter` (`crate::scanner::SymbolFilter`)
- Produces:
  - `pub const BOT_CID_PREFIXES: &[&str] = &["grid_", "grid_ro_", "dca_", "dca_ro_", "trd_", "trd_ro_", "cls_", "ro_"];`
  - `pub fn classify_order_origin(cid: Option<&str>, known_bot_in_db: bool) -> OrderOrigin`
  - `pub struct ReconstructedSpotPosition { pub symbol: String, pub quantity: Decimal, pub avg_entry_price: Decimal, pub last_time_ms: i64, pub trade_ids: Vec<i64> }`
  - `pub fn reconstruct_spot_positions(trades: &[TradeRecord]) -> HashMap<String, ReconstructedSpotPosition>`
  - `pub enum SpotWalletReconcile { Adopt { position: ReconstructedSpotPosition, clamped_from: Option<Decimal> }, FlatDust { reconstructed_qty: Decimal, wallet_qty: Decimal } }`
  - `pub fn reconcile_spot_position_with_wallet(pos: ReconstructedSpotPosition, wallet_total: Decimal, filter: Option<SymbolFilter>) -> SpotWalletReconcile`
  - `pub enum OrphanOrderDecision { IgnoreManual, KeepActive, CancelOrphan { reason: &'static str } }`
  - `pub fn classify_open_order_for_orphan(order: &OrderRecord, active_universe: &[PairEntry]) -> OrphanOrderDecision`
  - `pub fn resolve_adopted_strategies(latest_db_strategy: Option<&str>, dynamic_strategies: &[String]) -> Vec<String>`

- [ ] **Step 1: Write the failing unit tests in `src/storage/reconcile.rs`**

Include tests covering Spec Section 7 (steps 4–5) and Review Focus #3:
- `test_classify_order_origin_bot_manual_unknown`: verifies all `BOT_CID_PREFIXES` and `known_bot_in_db = true` return `OrderOrigin::Bot`; non-empty non-bot CID returns `OrderOrigin::Manual`; `None`/`""` with `known_bot_in_db = false` returns `OrderOrigin::Unknown`.
- `test_reconstruct_spot_positions_ignores_manual_and_handles_partial_and_full_close`: feeds a mix of `Manual` BTCUSDT trades, `Bot` ETHUSDT buy 2 @ 100 + buy 1 @ 130 + partial sell 1 @ 150 (expects remaining `qty = 2`, `avg_entry = 110`), and `Bot` SOLUSDT buy 1 + full sell 1 (expects omitted from open map); also verifies manual-only coins produce no position.
- `test_reconcile_spot_wallet_clamps_manual_sell_and_drops_dust`:
  - `reconstructed_qty = 1.0`, `wallet_total = 0.4`, `step_size = 0.001`, `min_notional = 5`, `avg_entry = 100` -> `Adopt { position (qty = 0.4), clamped_from: Some(1.0) }`.
  - `reconstructed_qty = 1.0`, `wallet_total = 0.9995`, `step_size = 0.001` (within 1 `step_size` tolerance) -> `Adopt { position (qty = 1.0), clamped_from: None }`.
  - `reconstructed_qty = 1.0`, `wallet_total = 0.01`, `avg_entry = 100`, `min_notional = 5` (notional `1.0 < 5`) -> `FlatDust`.
- `test_classify_open_order_for_orphan_cases`:
  - `OrderOrigin::Manual` -> `IgnoreManual`
  - `OrderOrigin::Bot` on symbol outside `active_universe` -> `CancelOrphan { reason: "out_of_universe" }`
  - `OrderOrigin::Bot` on symbol in `active_universe` with `strategy_id = "grid"` when pair only runs `["trend_momentum"]` (or `strategy_id = "router"`/`"unknown"`) -> `CancelOrphan { reason: "strategy_mismatch" }`
  - `OrderOrigin::Bot` matching `(symbol, market)` and active strategies -> `KeepActive`
- `test_resolve_adopted_strategies_fallback_chain`: known strategy in `KNOWN_STRATEGIES` -> `[that]`; unknown/None -> `dynamic_strategies` if non-empty -> else `["trend_momentum"]`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test --lib storage::reconcile::tests`
Expected: FAIL (`module 'reconcile' not found`).

- [ ] **Step 3: Implement `src/storage/reconcile.rs` and export `pub mod reconcile;` in `src/storage/mod.rs`**

- Replay Spot `TradeRecord`s using exact Spot long accounting (filter `market == MarketKind::Spot && origin == OrderOrigin::Bot`, sort by `(time_ms, trade_id)`, `BUY` updates weighted average entry `(cur_val + qty*price)/(cur_qty + qty)`, `SELL` reduces `cur_qty` down to `Decimal::ZERO`; when `cur_qty == 0`, reset `trade_ids` and `avg_entry_price = 0`).
- Wallet clamp check: only clamp when `wallet_total + step_size < pos.quantity` (avoid false discrepancy warnings from tiny rounding dust), flooring `wallet_total` by `filter.floor_qty` when a filter is present.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test --lib storage::reconcile::tests`
Expected: PASS (all 5 reconcile tests pass).

- [ ] **Step 5: Commit**

```bash
git add src/storage/mod.rs src/storage/reconcile.rs
git commit -m "feat(storage): add Spot position reconstruction and orphan classification logic"
```

---

### Task 4: Sticky Daily Drawdown Persistence in `BotRiskManager` (`src/risk.rs`)

**Files:**
- Modify: `src/risk.rs:1-130,333-405`

**Interfaces:**
- Consumes: `HistoryStore`, `DailyRiskStateRecord` (`crate::storage`)
- Produces:
  - Existing `pub fn new(config: RiskConfig) -> Self` (delegates to `with_storage(config, HistoryStore::disabled(), true, None)`)
  - `pub fn with_storage(config: RiskConfig, store: HistoryStore, testnet: bool, initial_state: Option<DailyRiskStateRecord>) -> Self`
  - `daily_risk_state: Arc<Mutex<(NaiveDate, Decimal, bool)>>` (`date_utc`, `peak_equity_usdt`, `drawdown_breached`)

- [ ] **Step 1: Write the failing test in `src/risk.rs`**

Add `test_sticky_daily_drawdown_persists_across_rebound_restart_and_resets_next_utc_day` in `src/risk.rs::tests`:
1. Open `HistoryStore::open_in_memory()`, create `BotRiskManager::with_storage(cfg, store.clone(), true, None)`.
2. Set USDT balance = `1000`, call `risk.check(...)` -> approved (peak = 1000).
3. Drop USDT balance to `940` (6% >= 5% limit) -> `risk.check(...)` refuses new open (`drawdown_breached = true` latched).
4. Rebound USDT balance back to `995` (0.5% < 5% limit) -> `risk.check(...)` STILL refuses new open (sticky!).
5. `rt.block_on(store.flush())`, load `DailyRiskStateRecord` for `(today, true)` (`assert!(loaded.drawdown_breached)`), construct a fresh `BotRiskManager::with_storage(cfg, store.clone(), true, Some(loaded))` -> STILL refuses new open at `995`.
6. Construct `BotRiskManager::with_storage(cfg, store, true, Some(DailyRiskStateRecord { date_utc: today - chrono::Days::new(1), testnet: true, peak_equity_usdt: dec!(1000), last_equity_usdt: dec!(900), drawdown_breached: true, updated_at_ms: 0 }))` -> at `995` today it resets and approves new open!

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test --lib risk::tests::test_sticky_daily_drawdown_persists_across_rebound_restart_and_resets_next_utc_day`
Expected: FAIL (`BotRiskManager::with_storage` not found).

- [ ] **Step 3: Implement `BotRiskManager::with_storage` and sticky latch in `src/risk.rs`**

- If `initial_state` matches `today = Utc::now().date_naive()`, seed `(today, s.peak_equity_usdt.max(Decimal::ZERO), s.drawdown_breached)`; otherwise `(today, Decimal::ZERO, false)`.
- In `is_daily_drawdown_breached`:
  - If `guard.0 == today && guard.2`, return `true` immediately.
  - On `guard.0 != today`: reset `*guard = (today, current.max(Decimal::ZERO), false)` and persist via `self.persist_daily_state(&guard, current)`.
  - Compute `breached`: `current <= Decimal::ZERO || (guard.1 > Decimal::ZERO && (guard.1 - current) * Decimal::from(100) / guard.1 >= self.config.max_daily_drawdown_pct)`.
  - Update `guard.1` if `current > guard.1`; if `breached`, set `guard.2 = true`. Whenever peak rose or `breached` transitioned to `true`, persist via `self.store.upsert_daily_risk_state(...)`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test --lib risk::tests`
Expected: PASS (all risk tests pass).

- [ ] **Step 5: Commit**

```bash
git add src/risk.rs
git commit -m "feat(risk): persist sticky daily drawdown circuit-breaker in SQLite"
```

---

### Task 5: Binance Execution Persistence, Manual-Order Isolation, & Reconciliation Helpers (`src/execution/`)

**Files:**
- Modify: `src/execution/mod.rs:254-309,560-666`
- Modify: `src/execution/spot.rs:140-480,690-1056`
- Modify: `src/execution/futures.rs:196-375,439-482,717-1036`
- Modify: `src/supervisor.rs:45-67,117-134,460-497` (temporarily set `store: None, session_id: None` in `BinanceExecutionConfig` literals until Task 6)
- Modify: `tests/testnet_e2e.rs:149-160,435-446` (set `store: None, session_id: None` in `BinanceExecutionConfig` literals)

**Interfaces:**
- Consumes: `HistoryStore`, `OrderOrigin`, `OrderRecord`, `TradeRecord`, `OrphanEventRecord` (`crate::storage::models`), `classify_order_origin` (`crate::storage::reconcile`)
- Produces:
  - `BinanceExecutionConfig` gains `pub store: Option<HistoryStore>` and `pub session_id: Option<String>` (with `Debug` printing `has_store: bool`).
  - `pub fn should_filter_manual_order(store_active: bool, origin: OrderOrigin) -> bool` in `src/execution/mod.rs`.
  - Pure Binance-to-canonical mappers (used both at runtime and offline unit tests):
    - `src/execution/spot.rs`: `spot_all_order_to_record`, `spot_exec_report_to_order_record`, `spot_exec_report_to_trade_record`, `spot_my_trade_to_record`
    - `src/execution/futures.rs`: `futures_all_order_to_record`, `futures_order_trade_update_to_order_record`, `futures_order_trade_update_to_trade_record`, `futures_account_trade_to_record`
  - Client reconciliation methods:
    - `BinanceSpotClient`:
      - `pub async fn fetch_all_open_orders_unfiltered(&self) -> anyhow::Result<Vec<OrderRecord>>`
      - `pub async fn fetch_all_orders_since(&self, symbol: &str, start_ms: i64, from_order_id: Option<i64>) -> anyhow::Result<Vec<OrderRecord>>`
      - `pub async fn fetch_trade_records_since(&self, symbol: &str, start_ms: i64, from_trade_id: Option<i64>) -> anyhow::Result<Vec<TradeRecord>>`
      - `pub async fn cancel_order_by_id(&self, symbol: &str, order_id: i64) -> anyhow::Result<Option<OrderRecord>>`
      - `pub async fn fetch_all_spot_balances(&self) -> anyhow::Result<HashMap<String, Decimal>>`
    - `BinanceFuturesClient`:
      - `pub async fn fetch_all_open_orders_unfiltered(&self) -> anyhow::Result<Vec<OrderRecord>>`
      - `pub async fn fetch_all_orders_since(&self, symbol: &str, start_ms: i64, from_order_id: Option<i64>) -> anyhow::Result<Vec<OrderRecord>>`
      - `pub async fn fetch_trade_records_since(&self, symbol: &str, start_ms: i64, from_trade_id: Option<i64>) -> anyhow::Result<Vec<TradeRecord>>`
      - `pub async fn cancel_order_by_id(&self, symbol: &str, order_id: i64) -> anyhow::Result<Option<OrderRecord>>`
      - `pub async fn fetch_positions_with_fallback(&self) -> anyhow::Result<Vec<(String, Side, Decimal, Decimal)>>`

- [ ] **Step 1: Write the failing unit tests in `src/execution/mod.rs`, `src/execution/spot.rs`, and `src/execution/futures.rs`**

Add:
1. In `src/execution/mod.rs`: `test_manual_order_filter_only_excludes_manual_when_store_active` asserting `should_filter_manual_order(true, OrderOrigin::Manual) == true`, `should_filter_manual_order(true, OrderOrigin::Bot) == false`, `should_filter_manual_order(false, OrderOrigin::Manual) == false` *(Review Focus #5)*.
2. In `src/execution/spot.rs`: `test_spot_execution_report_and_rest_mappers_preserve_binance_fields_and_raw_json` testing `AllOrdersResponseInner` (`cummulative_quote_qty`, `order_list_id`, `stop_price`, `orig_quote_order_qty`), `ExecutionReport` -> `OrderRecord` + `TradeRecord`, and `MyTradesResponseInner` -> `TradeRecord` (`is_maker`, `is_best_match`, `commission_asset`, `raw_json` valid JSON).
3. In `src/execution/futures.rs`: `test_futures_order_trade_update_and_rest_mappers_preserve_binance_fields_and_raw_json` testing `AllOrdersResponseInner` (`avg_price`, `cum_quote`, `reduce_only`, `position_side`), `OrderTradeUpdate` -> `OrderRecord` + `TradeRecord` (`realized_pnl`, `reduce_only`, `position_side`), and `AccountTradeListResponseInner` -> `TradeRecord`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test --lib execution::`
Expected: FAIL (`should_filter_manual_order` and mapper functions not found).

- [ ] **Step 3: Implement mappers, runtime SQLite recording, manual-order isolation, and reconciliation helpers**

- Update `BinanceExecutionConfig` in `src/execution/mod.rs` (and update struct literals in `src/supervisor.rs` and `tests/testnet_e2e.rs`).
- Wire `store.record_order(...)` and `store.record_trade(...)` in `open_order`, `cancel_order`, UDS stream callbacks, and `fetch_trades_for_symbols` / `fetch_trades_rest_for_symbols` in both `spot.rs` and `futures.rs` (note: in UDS callbacks `on_message` is synchronous, and `HistoryStore::record_*` is non-blocking fire-and-forget via unbounded channel so it works directly inside `on_message`!).
- Filter `Manual` orders from `fetch_open_orders` (WS & REST) and UDS `OrderSnapshot` only when `self.config.store.is_some()` (still recording them to SQLite `orders` + `orphan_events`).
- Note on `binance-sdk` Futures `AllOrdersParams` (`vendors/binance-connector-rust/src/derivatives_trading_usds_futures/rest_api/apis/trade_api.rs`): `symbol` is required by Binance `/fapi/v1/allOrders` at runtime even though the generated builder marks it optional (`Option<String>`), so always pass `.symbol(symbol.to_uppercase())` in `BinanceFuturesClient::fetch_all_orders_since`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test --lib execution:: && cargo check --tests`
Expected: PASS (all execution unit tests and test target compilation pass).

- [ ] **Step 5: Commit**

```bash
git add src/execution/mod.rs src/execution/spot.rs src/execution/futures.rs src/supervisor.rs tests/testnet_e2e.rs
git commit -m "feat(execution): record canonical Binance orders/trades, isolate manual orders, and add reconciliation helpers"
```

---

### Task 6: Startup Multi-Market Orphan Reconciliation & Lifecycle Wiring in `UniverseSupervisor` (`src/supervisor.rs`)

**Files:**
- Modify: `src/supervisor.rs:1-460`

**Interfaces:**
- Consumes: `HistoryStore`, `OrderOrigin`, `OrphanEventRecord`, `SyncCursorRecord`, `reconcile::*` (`crate::storage`), `BotRiskManager::with_storage` (`crate::risk`), `BinanceSpotClient` & `BinanceFuturesClient` reconciliation methods (`crate::execution`)
- Produces:
  - `pub fn has_spot_credentials(config: &BotConfig) -> bool`
  - `pub fn has_futures_credentials(config: &BotConfig) -> bool`
  - `pub fn build_spot_execution_config(config: &BotConfig, symbols: Vec<String>, store: Option<HistoryStore>, session_id: Option<String>) -> BinanceExecutionConfig`
  - Updated `pub fn build_futures_execution_config(config: &BotConfig, symbols: Vec<String>, store: Option<HistoryStore>, session_id: Option<String>) -> BinanceExecutionConfig` (update existing test in `src/supervisor.rs`)
  - Pure testable helpers:
    - `pub fn apply_adopted_positions_to_universe(universe: &mut Vec<PairEntry>, adopted: Vec<PairEntry>)`
    - `pub fn restore_spot_positions(state: &mut EngineState<DefaultGlobalData, BotInstrumentData>, spot_positions: &HashMap<String, ReconstructedSpotPosition>)`
  - Full 6-step startup reconciliation in `UniverseSupervisor::run` + post-reload orphan check + `store.flush().await` on reload and Ctrl-C shutdown.

- [ ] **Step 1: Write the failing unit tests in `src/supervisor.rs`**

Add two tests inside `src/supervisor.rs::tests`:
1. `test_credential_probing_helpers_detect_spot_and_futures_markets`: verifies `has_spot_credentials` / `has_futures_credentials` for Spot-only Ed25519 config (`api_key + private_key_path` -> both true if `api_key` present, false if `api_key` None), Futures-only HMAC (`futures_api_key + futures_api_secret` with `api_key: None` -> `has_spot == false`, `has_futures == true`), and empty credentials.
2. `test_adopt_orphan_positions_merges_universe_and_restores_spot_positions`: verifies `apply_adopted_positions_to_universe` adds missing `(symbol, market)` without duplicating existing ones, and `restore_spot_positions` populates `inst.position.current` for matching Spot instruments with `side == Side::Buy`, `quantity_abs == pos.quantity`, `price_entry_average == pos.avg_entry_price` without touching Futures instruments of the same symbol.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test --lib supervisor::tests`
Expected: FAIL (`has_spot_credentials`, `apply_adopted_positions_to_universe`, `restore_spot_positions` not found).

- [ ] **Step 3: Implement multi-market startup reconciliation & lifecycle wiring in `src/supervisor.rs`**

Implementation flow in `UniverseSupervisor::run`:
1. **Open `HistoryStore` & `session_id`:** if `config.storage.enabled`, `HistoryStore::open(&config.storage.db_path)?`, else `HistoryStore::disabled()`. Generate `session_id` (e.g. `format!("sess-{}", Utc::now().timestamp_millis())`).
2. **Restore `BotRiskManager`:** `let initial_risk = store.load_daily_risk_state(Utc::now().date_naive(), config.testnet).await?; let risk = BotRiskManager::with_storage(config.risk.clone(), store.clone(), config.testnet, initial_risk);`.
3. **Determine probed markets:**
   - `probe_spot = has_spot_credentials(&config)` (note: if `!probe_spot` but SQLite has active Spot bot records, log `warn!` that Spot credentials are missing so Spot reconciliation cannot call REST).
   - `probe_futures = has_futures_credentials(&config)`.
4. **Offline gap catch-up (before position/order reconciliation):**
   - Collect target symbols per market: `universe ∪ store.list_non_terminal_order_symbols(config.testnet).await? ∪ spot_bot_trade_symbols`.
   - Backfill window start = `Utc::now().timestamp_millis() - i64::from(config.storage.startup_backfill_days) * 86_400_000`.
   - For each probed `(market, symbol)`: fetch `all_orders` since `sync_cursor("orders")` (or window start) -> record via `store.record_order` -> `store.flush().await?` -> fetch `my_trades`/`account_trade_list` since `sync_cursor("trades")` (or window start) -> record via `store.record_trade` -> update `sync_cursors`. Treat API permission errors on unconfigured markets as `warn!`, non-fatal.
   - `store.flush().await?` so all trades & orders are visible to reads.
5. **Detect & adopt orphan positions:**
   - **Futures** (if `probe_futures`): call `fetch_positions_with_fallback()`, for each open `(sym, side, qty, entry)` where `(sym, Futures)` not in `universe`, look up `store.latest_bot_strategy_for_symbol(...)`, call `resolve_adopted_strategies`, push to `adopted`, log `orphan_events(kind="orphan_position", reason="futures_exchange_position", action="adopted")`, and merge into `universe`.
   - **Spot** (if `probe_spot`): reconstruct via `reconstruct_spot_positions(&store.list_spot_bot_trades(config.testnet).await?)`, fetch `fetch_all_spot_balances()`, fetch `SymbolFilter` for reconstructed symbols, call `reconcile_spot_position_with_wallet`; for `Adopt`, record `position_discrepancy` (`clamped`) if `clamped_from.is_some()`, adopt `(sym, Spot)` if missing from `universe`, record `orphan_position` (`spot_reconstructed`, `adopted`), and keep in `adopted_spot_positions: HashMap<String, ReconstructedSpotPosition>` for `restore_spot_positions(&mut state, &adopted_spot_positions)` on session 1.
   - Also keep Spot positions carried across reloads via `carried_positions`!
6. **Detect & auto-cancel orphan orders across all symbols:**
   - For each probed market (`probe_spot`, `probe_futures`), call `fetch_all_open_orders_unfiltered()` (non-fatal `warn!` on permission error for unconfigured market).
   - Record all returned orders in `store`, then evaluate `classify_open_order_for_orphan(&ord, &universe)`:
     - `IgnoreManual` -> `store.record_orphan_event(..., kind="manual_order_observed", reason="manual_ignored", action="ignored")`
     - `CancelOrphan { reason }` -> call `cancel_order_by_id(&ord.symbol, ord.order_id)`, update SQLite `orders` on success (or log `cancel_failed`), and record `orphan_events(kind="orphan_order", reason, action="canceled" | "cancel_failed")`.
     - `KeepActive` -> leave resting on Binance.
   - `store.flush().await?`.
7. **Session Engine Loop, Reload & Shutdown:**
   - Pass `Some(store.clone())` and `Some(session_id.clone())` to Spot & Futures `BinanceExecutionConfig`.
   - On `LoopAction::Reload`: after `system.shutdown().await?`, run quick orphan order cleanup on any bot open orders for symbols/strategies no longer in `next_universe`, then `let _ = store.flush().await;`.
   - On `LoopAction::Shutdown`: call `let _ = store.flush().await;` before returning `Ok(())`.

- [ ] **Step 4: Run full verification suite**

Run: `cargo test && cargo clippy --all-targets`
Expected: PASS (all unit tests pass, zero compiler or clippy warnings).

- [ ] **Step 5: Commit**

```bash
git add src/supervisor.rs
git commit -m "feat(supervisor): wire SQLite history, sticky risk state, and Option A orphan reconciliation"
```

---

## Self-Review Checklist (Completed)

- **Spec coverage:** Every section of `2026-11-28-sqlite-history-orphan-risk-design.md` (Section 3 Constraints, Section 5 DDL/Monotonic Upsert/Bidirectional Enrichment, Section 6.1–6.4 Modules, Section 7 6-step Multi-Market Orphan Reconciliation, Section 9 Verification) maps to Tasks 1–6.
- **Step scan:** Every step specifies exact file paths, signatures, assertions, commands, and expected outputs with zero `"TBD"` placeholders.
- **Type consistency:** `HistoryStore`, `StorageConfig`, `OrderOrigin`, `OrderRecord`, `TradeRecord`, `DailyRiskStateRecord`, `OrphanEventRecord`, `SyncCursorRecord`, `ReconstructedSpotPosition`, `SpotWalletReconcile`, `OrphanOrderDecision`, `BotRiskManager::with_storage`, `BinanceExecutionConfig`, and `UniverseSupervisor` helpers use identical names and signatures across all tasks.
- **Review Focus:** All 5 uncovered edge cases are explicitly pinned with named tests in Tasks 2, 3, 4, and 5.
