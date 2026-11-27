# Spesifikasi Desain: SQLite Order & Trade History, Risk State Persistence, dan Orphan Management

**Tanggal:** 2026-11-28  
**Proyek:** `binance-bot.rs`  
**Status:** Draft menunggu persetujuan  

---

## 1. Ringkasan (Intent & Why)

Dokumen ini merancang subsistem persistensi **order history** dan **trade history** berbasis **SQLite** dengan struktur tabel yang mengikuti skema resmi **Binance Exchange (Spot & USDⓈ-M Futures)**. Subsistem ini dibangun sebagai fondasi langsung untuk dua kebutuhan operasional kritis yang belum ada di bot saat ini:

1. **Risk Management Lintas-Restart:**
   - Menyimpan `daily_peak_usdt` dan status `drawdown_breached` di `BotRiskManager` (`src/risk.rs`) ke SQLite agar batas `max_daily_drawdown_pct` tidak ikut ter-reset saat bot restart di hari UTC yang sama.
   - Menyediakan riwayat `trades` milik bot yang terverifikasi untuk merekonstruksi posisi Spot setelah restart (mengisi celah di `src/supervisor.rs` yang sebelumnya hanya mengambil posisi Futures saat startup).
   - Memisahkan secara tegas order/posisi milik bot vs manual agar manajemen risiko dan pembatalan otomatis tidak salah sasaran.

2. **Orphan Management (Opsi A — Cancel Orphan Orders Bot + Adopsi Orphan Positions):**
   - Saat startup maupun reload universe, bot melakukan rekonsiliasi lintas seluruh simbol di akun Binance:
     - **Orphan orders milik bot** (order terbuka di luar universe aktif atau milik strategi yang sudah tidak aktif pada pair tersebut) **dibatalkan otomatis** melalui REST API dan dicatat ke SQLite.
     - **Orphan positions** (posisi Futures terbuka dari exchange maupun posisi Spot hasil rekonstruksi trade bot yang terverifikasi saldo wallet) **diadopsi** ke universe aktif sebagai *retained* agar tetap terhitung dalam batas risk dan dikelola/ditutup secara normal.
     - **Order & aset manual user** (`origin != 'bot'`) **tidak pernah disentuh/dibatalkan** dan dicatat sebagai observasi pasif.

3. **Kompatibilitas Web UI (`GET /api/history`):**
   - Query read-only di `HistoryStore` dirancang agar langsung dapat menyuplai data ke endpoint `/api/history` pada spesifikasi Web UI (`docs/superpowers/specs/2026-11-28-web-ui-axum-svelte-design.md`).

---

## 2. Goals, Non-Goals, dan Anti-Goals

### Goals
- Menyediakan modul persistensi SQLite (`rusqlite` dengan fitur `bundled`, mode WAL) di `src/storage/` yang berjalan dalam satu proses binary Rust tanpa server eksternal.
- Menyimpan tabel `orders` dan `trades` yang mencerminkan superset field resmi Binance Spot (`AllOrdersResponseInner`, `MyTradesResponseInner`, `ExecutionReport`) dan USDⓈ-M Futures (`AllOrdersResponseInner`, `AccountTradeListResponseInner`, `OrderTradeUpdate`), ditambah `raw_json` untuk zero data loss.
- Mengimplementasikan **Orphan Management Opsi A** di `UniverseSupervisor::run` (`src/supervisor.rs`) dan klien eksekusi (`src/execution/`).
- Menyimpan dan memulihkan state drawdown harian (`daily_risk_state`) di `BotRiskManager` (`src/risk.rs`).
- Menyediakan API query terstruktur (`list_orders`, `list_trades`, `list_orphan_events`, `get_daily_risk_state`) untuk diagnostik CLI maupun Web UI di masa depan.

### Non-Goals
- Tidak memodifikasi kode di dalam `vendors/barter-rs` maupun `vendors/binance-connector-rust`.
- Tidak mengaktifkan `AuditMode::Enabled` pada `barter` Engine untuk menulis stream market tick ke SQLite.
- Tidak melakukan *market-close* / *cut-loss* paksa terhadap posisi orphan saat startup (sesuai Opsi A).
- Tidak membangun backend/frontend Web UI Axum + Svelte 5 di dalam lingkup perubahan ini.

### Anti-Goals
- **Jangan pernah** membatalkan order manual user (`origin != 'bot'`) saat orphan cleanup, reload universe, maupun Ctrl-C shutdown.
- **Jangan pernah** mengadopsi saldo koin Spot manual milik user sebagai posisi bot (rekonstruksi Spot hanya boleh menghitung `trades` dengan `origin = 'bot'`, lalu di-clamp ke saldo wallet riil).
- **Jangan pernah** memblokir hot-path `barter` Engine dengan I/O disk SQLite yang sinkron.
- **Jangan pernah** mencampur data Testnet dan Mainnet: seluruh Primary Key, indeks, dan query wajib memisahkan berdasarkan `testnet` (`0` vs `1`).
- **Jangan pernah** menurunkan status order terminal (`FILLED`, `CANCELED`, `EXPIRED`, `EXPIRED_IN_MATCH`, `REJECTED`) kembali menjadi status aktif (`NEW`, `PARTIALLY_FILLED`) akibat snapshot REST yang datang terlambat atau lebih tua.

---

## 3. Constraints

- **Single Binary & Edition:** Tetap menggunakan crate `binance-bot` (`edition = "2024"`, `resolver = "3"`) tanpa dependensi runtime database eksternal.
- **Dependensi Baru (saat implementasi):**
  - `rusqlite = { version = "0.32", features = ["bundled"] }` (atau versi terbaru yang kompatibel di workspace).
  - `serde_json = "1.0"` untuk serialisasi `raw_json` dari payload/struct Binance SDK.
- **Presisi Finansial & Waktu:**
  - Seluruh angka harga, kuantitas, notional, komisi, dan PnL (`price`, `avg_price`, `stop_price`, `orig_qty`, `executed_qty`, `cum_quote_qty`, `qty`, `quote_qty`, `commission`, `realized_pnl`, `peak_equity_usdt`, `last_equity_usdt`) wajib disimpan sebagai `TEXT` (representasi string desimal eksak dari `rust_decimal::Decimal`), bukan `REAL`, untuk mencegah *floating-point drift*.
  - Seluruh timestamp disimpan sebagai `INTEGER` dalam epoch milliseconds (`*_ms`), konsisten 1:1 dengan API Binance.
- **Backward Compatibility Konfigurasi:**
  - Seksi baru `[storage]` pada `BotConfig` (`src/config.rs`) wajib bersifat opsional (`#[serde(default)]`) agar file `config.example.toml` dan seluruh unit test yang ada tetap valid sambil mempertahankan `#[serde(deny_unknown_fields)]`.
- **Kebersihan Repositori:**
  - `.gitignore` wajib mengecualikan `/data/`, `*.sqlite`, `*.sqlite-wal`, dan `*.sqlite-shm`.

---

## 4. Approaches Considered

### Pendekatan 1 — Tabel Terpadu Canonical Binance + `rusqlite` (Dipilih)
- **Deskripsi:** Satu tabel `orders` dan satu tabel `trades` dengan diskriminator `(market, testnet)` yang memuat superset field resmi Binance Spot & USDⓈ-M Futures + kolom `raw_json`, ditambah tabel `daily_risk_state`, `orphan_events`, `sync_cursors`, dan `schema_migrations`. Menggunakan `rusqlite` (`bundled`) mode WAL dengan satu *dedicated writer/query thread*.
- **Trade-off:** Terdapat beberapa kolom khusus Spot/Futures yang bernilai `NULL` pada market lawannya, namun query risk management lintas-market, rekonstruksi posisi Spot, deteksi orphan, dan endpoint `/api/history` jauh lebih ringkas dan cepat tanpa `UNION ALL`.
- **Alasan Dipilih:** Paling selaras dengan arsitektur *single-binary* bot ini, zero daemon eksternal, compile-time ringan, dan langsung memenuhi kebutuhan risk management, orphan handling, serta Web UI.

### Pendekatan 2 — Tabel Terpisah per Market (`spot_orders`, `spot_trades`, `futures_orders`, `futures_trades`)
- **Deskripsi:** Memisahkan 4 tabel inti agar masing-masing 1-to-1 dengan respons REST Spot dan USDⓈ-M Futures tanpa kolom nullable lintas-market, ditambah `VIEW` gabungan bila perlu.
- **Trade-off:** Lebih murni per endpoint, tetapi menduplikasi definisi skema, indeks, logika repository Rust, dan query gabungan di `BotRiskManager` serta `UniverseSupervisor`.

### Pendekatan 3 — Async `sqlx` (SQLite) + Event Log Penuh (`AuditMode::Enabled`)
- **Deskripsi:** Menggunakan `sqlx` dengan migrasi SQL terpisah dan merekam seluruh `EngineAudit` stream ke database.
- **Trade-off:** Menambah beban dependensi/compile-time secara signifikan dan membuat ukuran DB membengkak cepat oleh event market data yang tidak diperlukan oleh risk management maupun orphan handling.

---

## 5. Skema SQLite (Canonical Binance)

### 5.1 Konfigurasi Koneksi & PRAGMA
Setiap pembukaan koneksi SQLite di `src/storage/` wajib menjalankan:

```sql
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA foreign_keys = ON;
PRAGMA busy_timeout = 5000;
```

### 5.2 DDL Lengkap

```sql
CREATE TABLE IF NOT EXISTS schema_migrations (
    version       INTEGER PRIMARY KEY,
    applied_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
    market                     TEXT    NOT NULL CHECK (market IN ('spot', 'futures')),
    testnet                    INTEGER NOT NULL CHECK (testnet IN (0, 1)),
    symbol                     TEXT    NOT NULL,
    order_id                   INTEGER NOT NULL,
    client_order_id            TEXT    NOT NULL,
    orig_client_order_id       TEXT,
    order_list_id              INTEGER,
    side                       TEXT    NOT NULL,
    position_side              TEXT,
    order_type                 TEXT    NOT NULL,
    orig_type                  TEXT,
    time_in_force              TEXT,
    status                     TEXT    NOT NULL,
    price                      TEXT    NOT NULL,
    avg_price                  TEXT,
    stop_price                 TEXT,
    orig_qty                   TEXT    NOT NULL,
    executed_qty               TEXT    NOT NULL,
    cum_quote_qty              TEXT,
    orig_quote_order_qty       TEXT,
    reduce_only                INTEGER,
    close_position             INTEGER,
    is_working                 INTEGER,
    working_time_ms            INTEGER,
    working_type               TEXT,
    price_protect              INTEGER,
    self_trade_prevention_mode TEXT,
    good_till_date_ms          INTEGER,
    reject_reason              TEXT,
    expiry_reason              TEXT,
    time_ms                    INTEGER NOT NULL,
    update_time_ms             INTEGER NOT NULL,

    -- Metadata internal bot
    strategy_id                TEXT    NOT NULL,
    origin                     TEXT    NOT NULL CHECK (origin IN ('bot', 'manual', 'unknown')),
    session_id                 TEXT,
    source                     TEXT    NOT NULL,
    raw_json                   TEXT,
    updated_at_local_ms        INTEGER NOT NULL,

    PRIMARY KEY (market, testnet, symbol, order_id)
);

CREATE INDEX IF NOT EXISTS idx_orders_cid
    ON orders (market, testnet, client_order_id);
CREATE INDEX IF NOT EXISTS idx_orders_status_symbol
    ON orders (market, testnet, status, symbol);
CREATE INDEX IF NOT EXISTS idx_orders_symbol_time
    ON orders (market, testnet, symbol, update_time_ms DESC);
CREATE INDEX IF NOT EXISTS idx_orders_strategy_time
    ON orders (strategy_id, update_time_ms DESC);

CREATE TABLE IF NOT EXISTS trades (
    market                TEXT    NOT NULL CHECK (market IN ('spot', 'futures')),
    testnet               INTEGER NOT NULL CHECK (testnet IN (0, 1)),
    symbol                TEXT    NOT NULL,
    trade_id              INTEGER NOT NULL,
    order_id              INTEGER NOT NULL,
    order_list_id         INTEGER,
    client_order_id       TEXT,
    side                  TEXT    NOT NULL,
    position_side         TEXT,
    price                 TEXT    NOT NULL,
    qty                   TEXT    NOT NULL,
    quote_qty             TEXT    NOT NULL,
    commission            TEXT    NOT NULL,
    commission_asset      TEXT,
    commission_quote_usdt TEXT,
    realized_pnl          TEXT,
    is_buyer              INTEGER,
    is_maker              INTEGER,
    is_best_match         INTEGER,
    time_ms               INTEGER NOT NULL,

    -- Metadata internal bot
    strategy_id           TEXT    NOT NULL,
    origin                TEXT    NOT NULL CHECK (origin IN ('bot', 'manual', 'unknown')),
    session_id            TEXT,
    source                TEXT    NOT NULL,
    raw_json              TEXT,
    inserted_at_local_ms  INTEGER NOT NULL,

    PRIMARY KEY (market, testnet, symbol, trade_id)
);

CREATE INDEX IF NOT EXISTS idx_trades_order
    ON trades (market, testnet, symbol, order_id);
CREATE INDEX IF NOT EXISTS idx_trades_replay
    ON trades (market, testnet, symbol, time_ms ASC, trade_id ASC);
CREATE INDEX IF NOT EXISTS idx_trades_time_desc
    ON trades (market, testnet, time_ms DESC);
CREATE INDEX IF NOT EXISTS idx_trades_strategy_time
    ON trades (strategy_id, time_ms DESC);

CREATE TABLE IF NOT EXISTS daily_risk_state (
    date_utc          TEXT    NOT NULL,
    testnet           INTEGER NOT NULL CHECK (testnet IN (0, 1)),
    peak_equity_usdt  TEXT    NOT NULL,
    last_equity_usdt  TEXT    NOT NULL,
    drawdown_breached INTEGER NOT NULL DEFAULT 0 CHECK (drawdown_breached IN (0, 1)),
    updated_at_ms     INTEGER NOT NULL,

    PRIMARY KEY (date_utc, testnet)
);

CREATE TABLE IF NOT EXISTS orphan_events (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    detected_at_ms  INTEGER NOT NULL,
    session_id      TEXT    NOT NULL,
    market          TEXT    NOT NULL CHECK (market IN ('spot', 'futures')),
    testnet         INTEGER NOT NULL CHECK (testnet IN (0, 1)),
    symbol          TEXT    NOT NULL,
    kind            TEXT    NOT NULL CHECK (kind IN ('orphan_order', 'orphan_position', 'manual_order_observed', 'position_discrepancy')),
    order_id        INTEGER,
    client_order_id TEXT,
    side            TEXT,
    qty             TEXT,
    price           TEXT,
    reason          TEXT    NOT NULL,
    action          TEXT    NOT NULL CHECK (action IN ('canceled', 'cancel_failed', 'adopted', 'clamped', 'ignored')),
    detail          TEXT
);

CREATE INDEX IF NOT EXISTS idx_orphan_events_time
    ON orphan_events (testnet, detected_at_ms DESC);
CREATE INDEX IF NOT EXISTS idx_orphan_events_symbol
    ON orphan_events (market, testnet, symbol);

CREATE TABLE IF NOT EXISTS sync_cursors (
    market        TEXT    NOT NULL CHECK (market IN ('spot', 'futures')),
    testnet       INTEGER NOT NULL CHECK (testnet IN (0, 1)),
    symbol        TEXT    NOT NULL,
    stream_kind   TEXT    NOT NULL CHECK (stream_kind IN ('orders', 'trades')),
    last_id       INTEGER,
    last_time_ms  INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,

    PRIMARY KEY (market, testnet, symbol, stream_kind)
);
```

### 5.3 Aturan Upsert Monotonik (`orders`)
Saat `ON CONFLICT (market, testnet, symbol, order_id) DO UPDATE`, pembaruan wajib menjaga prinsip monotonik berikut:
1. **Proteksi Status Terminal:** Status terminal adalah `FILLED`, `CANCELED`, `EXPIRED`, `EXPIRED_IN_MATCH`, dan `REJECTED`. Jika baris eksisting sudah berstatus terminal dan incoming status masih non-terminal (`NEW`, `PARTIALLY_FILLED`, `PENDING_CANCEL`), maka `status`, `executed_qty`, `cum_quote_qty`, dan `update_time_ms` **tidak boleh turun kembali**.
2. **Urutan Timestamp:** Jika kedua status sama-sama non-terminal (atau sama-sama terminal), hanya timpa field eksekusi bila `excluded.update_time_ms >= orders.update_time_ms`. Jika status berpindah dari non-terminal ke terminal, status terminal selalu menang.
3. **Preservasi Identitas Bot:**
   - Jika `orders.origin = 'bot'`, jangan pernah menimpanya dengan `'unknown'` atau `'manual'` (dan pertahankan `orders.strategy_id` jika incoming `strategy_id = 'unknown'`).
   - Jika incoming membawa `client_order_id` tidak kosong dan kolom eksisting kosong, lengkapi.

### 5.4 Aturan Enrichment (`trades`)
Endpoint REST Binance `myTrades` (Spot) dan `userTrades` / `account_trade_list` (Futures) tidak selalu menyertakan `clientOrderId`. Oleh karena itu:
1. Saat menulis baris ke `trades` tanpa `client_order_id` (atau dengan `origin = 'unknown'`), writer melakukan lookup ke tabel `orders` berdasarkan `(market, testnet, symbol, order_id)`. Jika ditemukan, isi `client_order_id`, `strategy_id`, dan `origin` dari order induknya.
2. Sebaliknya, setiap kali `orders` di-upsert (misalnya saat `all_orders` REST atau `open_order` response masuk belakangan), jalankan update korelatif pada `trades` yang cocok di `(market, testnet, symbol, order_id)` yang masih berstatus `origin = 'unknown'`.
3. Pada `ON CONFLICT (market, testnet, symbol, trade_id) DO UPDATE`, pertahankan `origin = 'bot'` dan `strategy_id` yang sudah terisi agar backfill REST tidak menghapus atribusi strategi yang berasal dari UDS.

---

## 6. Arsitektur Modul & Integrasi Kode

### 6.1 Modul Baru `src/storage/`
Struktur yang diusulkan (detail internal diserahkan ke builder):
- `src/storage/mod.rs`: `HistoryStore` (cloneable, `Arc`-backed) dengan pola **single dedicated `std::thread`** pemilik `rusqlite::Connection`.
  - **Runtime Writes (Non-Blocking):** `record_order(...)`, `record_trade(...)`, `record_orphan_event(...)`, `upsert_daily_risk_state(...)`, `upsert_sync_cursor(...)` dikirim melalui `tokio::sync::mpsc::UnboundedSender<StoreCommand>`. Hot-path engine tidak pernah menunggu disk I/O.
  - **Sync Queries & Flush (Ordered):** Query (`load_daily_risk_state`, `list_orders`, `list_trades`, `list_open_bot_symbols`, `reconstruct_spot_bot_positions`, `get_sync_cursor`, `flush`) mengirim command + `tokio::sync::oneshot::Sender` ke channel yang **sama**, sehingga setiap query otomatis menjamin konsistensi *read-your-writes* terhadap seluruh write sebelumnya.
  - **Mode No-Op:** Jika `storage.enabled == false`, `HistoryStore::disabled()` mengembalikan handle no-op agar unit test atau mode tanpa disk tetap berjalan bersih.
- `src/storage/schema.rs`: Konstanta SQL DDL, PRAGMA init, runner `schema_migrations`.
- `src/storage/models.rs`: `OrderRecord`, `TradeRecord`, `OrderOrigin` (`Bot`, `Manual`, `Unknown`), `OrphanEventRecord`, `DailyRiskStateRecord`, `HistoryFilter`.
- `src/storage/reconcile.rs`: Fungsi murni rekonstruksi posisi Spot dari `Vec<TradeRecord>` (memakai aturan `barter::Position::update_from_trade`: average entry price, partial reduce, full close) dan helper klasifikasi orphan.

### 6.2 Perubahan di `src/config.rs`
Tambahkan struct opsional di `BotConfig`:

```rust
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct StorageConfig {
    pub enabled: bool,
    pub db_path: String,
    pub startup_backfill_days: u32,
}
```

- **Default:** `enabled = true`, `db_path = "data/binance_bot.sqlite"`, `startup_backfill_days = 7`.
- **Validasi:** Jika `storage.enabled == true`, `db_path.trim()` tidak boleh kosong dan `startup_backfill_days` berada di rentang `1..=90`.

### 6.3 Perubahan di `src/execution/` (`mod.rs`, `spot.rs`, `futures.rs`)
1. **Integrasi `HistoryStore`:**
   - Tambahkan `store: Option<HistoryStore>` (dan `session_id: String`) ke `BinanceExecutionConfig` (dengan `#[serde]` tidak terpengaruh karena struct ini bukan config TOML; `Debug` manual mencetak `has_store: bool`).
   - Rekam ke SQLite pada seluruh titik eksekusi:
     - Respons `open_order` & `cancel_order` (baik WS API maupun REST fallback) → `record_order`.
     - UDS `ExecutionReport` (Spot) & `OrderTradeUpdate` (Futures) → `record_order` + `record_trade` (dengan `raw_json`).
     - Backfill outage & REST poller (`my_trades` / `account_trade_list`) → `record_trade`.
2. **Helper REST Tambahan untuk Startup Reconciliation:**
   - **Spot (`BinanceSpotClient`):**
     - `fetch_all_open_orders_unfiltered()` → `GET /api/v3/openOrders` tanpa parameter `symbol`.
     - `fetch_all_orders_since(symbol, start_ms)` → `all_orders` terpaginasi dengan `start_time`.
     - `cancel_order_by_id(symbol, order_id)` → `delete_order` berdasarkan `order_id`.
     - `fetch_all_spot_balances()` → `get_account` untuk memverifikasi saldo aktual (`free + locked`) semua aset Spot.
   - **Futures (`BinanceFuturesClient`):**
     - `fetch_all_open_orders_unfiltered()` → `current_all_open_orders` tanpa parameter `symbol`.
     - `fetch_all_orders_since(symbol, start_ms)` → `all_orders` terpaginasi dengan `start_time`.
     - `cancel_order_by_id(symbol, order_id)` → `cancel_order` berdasarkan `order_id`.
3. **Klasifikasi `OrderOrigin` & Isolasi Order Manual:**
   - Fungsi `classify_order_origin(cid: Option<&str>, known_bot_in_db: bool) -> OrderOrigin`:
     - `Bot` jika `known_bot_in_db == true` atau `cid` berawalan `grid_`, `grid_ro_`, `dca_`, `dca_ro_`, `trd_`, `trd_ro_`, `cls_`, `ro_`.
     - `Manual` jika `cid` ada tetapi tidak berawalan prefix bot dan tidak tercatat `origin = 'bot'` di SQLite.
     - `Unknown` jika `cid` kosong dan belum ada di SQLite.
   - **Proteksi Shutdown/Reload:** Order dengan `origin == Manual` tetap disimpan ke SQLite (`orders`) dan dicatat ke `orphan_events(kind='manual_order_observed', action='ignored')`, tetapi **tidak diteruskan ke `EngineState.orders` / `OpenOrderTracker`** (di-filter pada `fetch_open_orders` dan UDS `OrderSnapshot` sebelum masuk ke channel engine). Dengan demikian, `system.cancel_orders(InstrumentFilter::None)` saat Ctrl-C atau reload **tidak akan pernah membatalkan order manual user**.

### 6.4 Perubahan di `src/risk.rs`
- `BotRiskManager` menerima optional `HistoryStore` + `testnet: bool` dan menyimpan state `(NaiveDate, Decimal, bool)` (`date_utc`, `daily_peak_usdt`, `drawdown_breached`).
- Saat konstruksi/startup, memulihkan `daily_peak_usdt` dan flag `drawdown_breached` dari tabel `daily_risk_state` untuk tanggal UTC hari ini (`Utc::now().date_naive()`).
- **Sticky Daily Circuit-Breaker:** Begitu `drawdown_pct >= max_daily_drawdown_pct` (atau `current <= 0`), `drawdown_breached` di-latch menjadi `true` dan dipersist ke `daily_risk_state`. Selama masih di tanggal UTC yang sama, `is_daily_drawdown_breached()` langsung mengembalikan `true` (*short-circuit*) dan memblokir pembukaan posisi baru meskipun *unrealized PnL* memantul naik atau bot di-restart.
- Saat tanggal UTC berganti, state di-reset (`drawdown_breached = false`, `daily_peak_usdt = current.max(0)`) dan dipersist secara non-blocking melalui `store.upsert_daily_risk_state(...)` (begitu pula setiap kali `daily_peak_usdt` mencetak rekor baru).

---

## 7. Orphan Management (Opsi A) & Alur Startup Reconciliation

Di dalam `UniverseSupervisor::run` (`src/supervisor.rs`), sebelum memulai `Engine` pada sesi pertama, dijalankan fase rekonsiliasi deterministik berikut:

```mermaid
flowchart TD
    S1["1. Buka HistoryStore & jalankan migrasi SQLite"] --> S2["2. Pulihkan daily_risk_state hari UTC ke BotRiskManager"]
    S2 --> S3["3. Sync offline gap: all_orders lalu my_trades / account_trade_list"]
    S3 --> S4["4. Deteksi & Adopsi Orphan Positions (Futures exchange + Spot rekonstruksi)"]
    S4 --> S5["5. Fetch all openOrders lintas akun -> Cancel orphan bot orders, abaikan manual"]
    S5 --> S6["6. Jalankan barter Engine dengan universe + posisi terpulihkan"]
```

### Rincian Langkah Startup & Runtime

1. **Inisialisasi Store & Session:** Buka `HistoryStore` (buat direktori induk `data/` jika belum ada), jalankan migrasi, buat `session_id` baru (mis. UUID/timestamp).
2. **Pulihkan Risk Harian:** Baca `daily_risk_state` untuk `(today_utc, testnet)` dan muat ke `BotRiskManager`.
3. **Sync Order & Trade Tertunda (Offline Gap Catch-up):**
   - Kumpulkan himpunan simbol target: `universe_awal ∪ simbol berstatus non-terminal di tabel orders ∪ simbol dengan posisi Spot bot terbuka di tabel trades`.
   - Untuk setiap `(market, symbol)` target:
     - Ambil `all_orders` sejak `sync_cursors(orders)` (atau `now - startup_backfill_days`) dan upsert ke `orders`.
     - Ambil `my_trades` / `account_trade_list` sejak `sync_cursors(trades)` (atau `now - startup_backfill_days`) dan upsert ke `trades`. Urutan `all_orders` **sebelum** `trades` wajib dijaga agar enrichment `order_id -> client_order_id/strategy_id/origin` akurat.
     - Perbarui `sync_cursors`.
4. **Deteksi & Adopsi Orphan Positions (Multi-Market Probing):**
   - **Cakupan Probing:** Rekonsiliasi startup memeriksa **kedua market** (Spot dan Futures) setiap kali kredensial untuk market tersebut tersedia (`api_key` untuk Spot/default; `futures_api_key` atau `api_key` untuk Futures) **atau** terdapat record bot aktif di SQLite untuk market tersebut — tidak hanya market yang tercantum di `static_pairs`/`scanner.markets`. Error izin API pada market yang tidak dipakai (mis. kunci Spot-only yang tidak memiliki izin Futures) diperlakukan sebagai peringatan *non-fatal* (`warn!`), bukan kegagalan startup.
   - **Futures:** Ambil semua posisi terbuka dari `fetch_positions_ws()` (`qty != 0`). Untuk setiap `(symbol, side, qty, entry_price)` yang belum ada di `universe`:
     - Tambahkan ke `universe` sebagai retained `PairEntry` (strategi: `strategy_id` bot terakhir di SQLite untuk `(Futures, symbol)` jika termasuk `KNOWN_STRATEGIES`; jika tidak ditemukan, gunakan `config.scanner.dynamic_strategies` jika tidak kosong atau fallback `["trend_momentum"]`).
     - Catat `orphan_events(kind='orphan_position', reason='futures_exchange_position', action='adopted')`.
   - **Spot:** Rekonstruksi posisi bersih dari `trades` (`market='spot'`, `testnet`, `origin='bot'`) urut `(time_ms ASC, trade_id ASC)`.
     - Untuk setiap simbol dengan `reconstructed_qty > 0`: cek saldo aktual wallet Spot (`free + locked` dari base asset).
     - Jika `wallet_total < reconstructed_qty` melebihi `step_size`: *clamp* `effective_qty = wallet_total` dan catat `orphan_events(kind='position_discrepancy', reason='wallet_below_reconstructed', action='clamped')`.
     - Jika `effective_qty > 0` dan `effective_qty * entry_price >= min_notional` (memakai `SymbolFilter` dari `BinanceScanner`): adopsi `(symbol, Spot)` ke `universe` jika belum ada, restore `Position` ke `EngineState`, dan catat `orphan_events(kind='orphan_position', reason='spot_reconstructed', action='adopted')`.
     - Saldo koin Spot yang tidak punya `reconstructed_qty > 0` dari `trades` bot **diabaikan** (dianggap aset manual user).
   - **Aktivasi Execution Client:** Jika adopsi orphan menambahkan pair pada market yang sebelumnya tidak ada di `static_pairs`/`scanner.markets`, `UniverseSupervisor` tetap menginstansiasi `ExecutionClient` market tersebut untuk sesi engine berjalan.
5. **Deteksi & Auto-Cancel Orphan Orders (Lintas Seluruh Akun):**
   - Panggil `fetch_all_open_orders_unfiltered()` untuk Spot dan Futures apabila kredensial market tersebut tersedia atau memiliki record aktif di SQLite (error izin API pada market yang tidak dipakai bersifat *non-fatal*).
   - Upsert seluruh open order ke tabel `orders`.
   - Untuk setiap open order:
     - Jika `origin != Bot`: catat `orphan_events(kind='manual_order_observed', reason='manual_ignored', action='ignored')`, jangan disentuh.
     - Jika `origin == Bot` dan (`(symbol, market)` tidak ada di `universe` pasca-adopsi **atau** `strategy_id` order bukan bagian dari strategi aktif pair tersebut — termasuk `router`/`cls_`/`unknown`): panggil `cancel_order_by_id(symbol, order_id)`, perbarui baris `orders` menjadi `CANCELED` saat sukses, dan catat `orphan_events(kind='orphan_order', reason='out_of_universe' | 'strategy_mismatch', action='canceled' | 'cancel_failed')`.
     - Jika `origin == Bot` dan cocok dengan `(symbol, market)` + strategi aktif: pertahankan di exchange agar engine/strategi (seperti Grid) melanjutkannya tanpa churn.
6. **Runtime, Reload Universe, & Graceful Shutdown:**
   - Pada reload universe: setelah `system.shutdown()`, jalankan verifikasi cepat orphan order terhadap simbol/strategi yang keluar jika ada cancel yang belum terkonfirmasi, lalu `store.flush().await`.
   - Pada Ctrl-C shutdown: `store.flush().await` dipanggil sebelum `UniverseSupervisor::run` berakhir agar seluruh write queue di thread SQLite tersimpan aman.

---

## 8. Keputusan yang Dibuat & Hal yang Diserahkan ke Builder

### Keputusan Desain yang Ditetapkan
- **Isolasi Order Manual:** Order manual (`origin == Manual`) tetap dicatat di SQLite & `orphan_events`, tetapi dikecualikan dari `EngineState.orders` sehingga `system.cancel_orders(InstrumentFilter::None)` saat shutdown/reload tidak pernah membatalkan order manual user. *(Catatan: konsekuensinya order manual tidak ikut memakan kuota `max_position_notional_usdt` di `BotRiskManager`; jika Anda menginginkan sebaliknya, ini mudah diubah).*
- **Probing Multi-Market Saat Startup:** Rekonsiliasi startup memeriksa kedua market (Spot & Futures) selama kredensial tersedia atau ada record aktif di SQLite, dengan error izin API pada market yang tidak dipakai diperlakukan *non-fatal*; jika posisi orphan diadopsi di market yang sebelumnya dinonaktifkan, execution client market tersebut otomatis diaktifkan untuk sesi berjalan.
- **Sticky Daily Drawdown Circuit-Breaker:** Sesuai pilihan operator, `drawdown_breached = true` mengunci pembukaan posisi baru sampai pergantian hari UTC (`00:00 UTC`) lintas rebound ekuitas maupun restart.
- **Retensi Order Bot yang Cocok saat Startup:** Order terbuka milik bot yang masih sesuai dengan pair & strategi di universe aktif tetap dipertahankan di exchange saat startup (tidak dibatalkan massal), agar order limit Grid tidak hilang sia-sia.
- **Konfigurasi Default `[storage]`:** `enabled = true`, `db_path = "data/binance_bot.sqlite"`, `startup_backfill_days = 7`.

### Diserahkan ke Builder
- Struktur internal file/submodule di bawah `src/storage/` dan penamaan helper internal.
- Strategi batching atau transaksi per-command di thread SQLite serta format pesan log `tracing`.
- Implementasi helper `:memory:` SQLite untuk unit test.

---

## 9. Strategi Verifikasi

1. **Unit Test SQLite (`:memory:`):**
   - Migrasi skema idempoten, PRAGMA WAL/FK aktif.
   - Upsert monotonik `orders`: status terminal (`FILLED`/`CANCELED`) tidak bisa diturunkan oleh snapshot `NEW`/`PARTIALLY_FILLED` yang lebih lama; `origin = 'bot'` tidak tertimpa oleh `'unknown'`.
   - Enrichment `trades`: trade dari `my_trades` tanpa `client_order_id` otomatis terisi `client_order_id`, `strategy_id`, dan `origin` dari tabel `orders` (baik saat order masuk lebih dulu maupun belakangan).
   - Isolasi `testnet = 1` vs `testnet = 0` di seluruh query.
   - Rekonstruksi posisi Spot dari `trades` (`origin = 'bot'` saja), termasuk partial close, full close, dan clamping ke saldo wallet aktual.
   - Persistensi & pemulihan `daily_risk_state` di `BotRiskManager`: memverifikasi latch *sticky* `drawdown_breached = true` tetap memblokir order baru saat ekuitas *rebound* dan setelah instance `BotRiskManager` baru dibuat di hari UTC yang sama, lalu reset saat berganti tanggal UTC.
   - Logika klasifikasi orphan order (`out_of_universe`, `strategy_mismatch`, `manual_ignored`) dan adopsi orphan position.
2. **Regresi & Kualitas Kode:**
   - `cargo test` (seluruh test lama & baru lulus).
   - `cargo clippy --all-targets` (zero warnings).
