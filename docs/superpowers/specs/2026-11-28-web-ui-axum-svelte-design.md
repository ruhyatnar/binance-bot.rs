# Spesifikasi Desain Web UI/UX & Arsitektur Axum + Svelte 5

**Tanggal:** 2026-11-28  
**Proyek:** `binance-bot.rs`  
**Status:** Disetujui untuk tahap desain (prioritas implementasi berikutnya: **Backend Axum**, lalu **Frontend Svelte 5**)

---

## 1. Ringkasan & Tujuan

Dokumen ini merancang antarmuka web (*single-operator execution desk*) untuk `binance-bot.rs` beserta kontrak backend **Axum** dan frontend **Svelte 5 + `lightweight-charts`**.

Seluruh rancangan diturunkan langsung dari arsitektur engine yang sudah berjalan di repositori ini:
- **`UniverseSupervisor`** (`src/supervisor.rs`): siklus hidup sesi engine `barter-rs`, rotasi universe berkala (`BinanceScanner`), penahanan posisi terbuka saat reload, pengecekan Futures One-Way Mode (`is_hedge_mode()`), dan graceful shutdown.
- **`BotConfig`** (`src/config.rs`): `static_pairs`, `[scanner]`, `[risk]`, `[strategies]`, validasi konflik strategi, batas EMA/RSI (`<= 200`), batas grid (`grid_spacing_pct * grid_levels < 1`), dan kredensial Spot/Futures (HMAC atau Ed25519 PEM).
- **`BotRiskManager`** (`src/risk.rs`): batas `max_order_notional_usdt`, `max_position_notional_usdt`, `max_open_positions`, `max_daily_drawdown_pct`, serta `futures_leverage` / `futures_isolated`.
- **`StrategyRouter`** (`src/strategy/mod.rs`, `grid.rs`, `trend.rs`, `dca.rs`): perutean strategi per `(symbol, market)`, penandaan `client_order_id` (`grid_`, `dca_ro_`, `trd_ro_`, `cls_`), serta state cooldown/step Smart DCA.
- **`BotInstrumentData` & `CandleAggregator`** (`src/market_data.rs`): riwayat candle hingga `MAX_CANDLE_HISTORY` (`200`), indikator EMA/RSI, dan pembaruan market stream (`src/ws_market_stream.rs`).

### Keputusan Desain yang Dikunci
1. **Tema:** Default **Terang (*Mineral Clearing Ledger*)** dengan **toggle mode malam (*Deep Maritime Slate*)** yang disimpan di `localStorage` dan menghormati `prefers-color-scheme` saat belum ada preferensi tersimpan.
2. **Visualisasi Chart:** **`lightweight-charts`** (TradingView Lightweight Charts) di dalam *inline drawer* per pair — menampilkan candlestick interaktif, overlay strategi, dan sinkronisasi tema otomatis saat toggle terang/gelap ditekan.
3. **Urutan Implementasi:** Dokumen ini disimpan terlebih dahulu. Pengembangan dimulai dari **Backend Axum** (state bridge, REST API, WebSocket stream, kontrol engine, keamanan), baru diikuti **Frontend Svelte 5**.

---

## 2. Sistem Desain UI/UX

### 2.1 Konsep Visual: *Mineral Clearing Ledger*
Antarmuka mengutamakan keterbacaan angka di bawah volatilitas pasar: latar mineral bernuansa sejuk, pembagian ruang dengan garis hairline `1px`, **tanpa** kartu KPI terpisah yang seragam, **tanpa** shadow kartu mengambang, dan **tanpa** dekorasi gradien. Warna jenuh hanya dipakai untuk makna operasional (profit/loss, status koneksi, batas risiko, dan aksi destruktif).

### 2.2 Token Warna (Light Default + Dark Toggle)

| Token CSS | Light: *Mineral Clearing Ledger* (Default) | Dark: *Deep Maritime Slate* | Peran |
| :--- | :--- | :--- | :--- |
| `--bg-canvas` | `#ECEFF3` | `#111822` | Kanvas latar utama aplikasi |
| `--bg-ledger` | `#F8FAFC` | `#182230` | Permukaan tabel utama, panel, dan bar atas |
| `--bg-well` | `#E1E6ED` | `#202C3D` | Track gauge risiko, sel aktif, dan inline drawer |
| `--ink-primary` | `#131C26` | `#E6EDF5` | Teks utama dan seluruh angka finansial |
| `--ink-muted` | `#536273` | `#8FA1B5` | Label sekunder, timestamp, batas kapasitas |
| `--border-hairline` | `#CFD8E3` | `#2A384C` | Garis pemisah struktural `1px` |
| `--accent-cobalt` | `#1A56A8` | `#4C8DF6` | Status live, fokus keyboard, tombol primer |
| `--semantic-pine` | `#146C43` | `#2FA37C` | Long, PnL positif, WS terhubung |
| `--semantic-carmine` | `#B42318` | `#E5534B` | Short, PnL negatif, drawdown breach, *Flatten all* |
| `--semantic-ochre` | `#9A5B06` | `#D99B38` | Badge Testnet, `CancelInFlight`, reconnect/backfill |

#### Token Sinkronisasi `lightweight-charts`
Saat tema berubah (attribute `data-theme="light" | "dark"` pada `<html>`), komponen `CandleChart.svelte` memanggil `chart.applyOptions(...)` menggunakan token berikut:

| Properti `lightweight-charts` | Light | Dark |
| :--- | :--- | :--- |
| `layout.background.color` | `#F8FAFC` | `#182230` |
| `layout.textColor` | `#536273` | `#8FA1B5` |
| `grid.vertLines.color` / `horzLines.color` | `#E1E6ED` | `#202C3D` |
| `crosshair.vertLine.color` / `horzLine.color` | `#1A56A8` (opacity `0.35`) | `#4C8DF6` (opacity `0.40`) |
| `candles.upColor` / `wickUpColor` | `#146C43` | `#2FA37C` |
| `candles.downColor` / `wickDownColor` | `#B42318` | `#E5534B` |
| Overlay Fast EMA / Slow EMA | `#1A56A8` / `#9A5B06` | `#4C8DF6` / `#D99B38` |
| PriceLine Buy / Sell / TP / Entry | Pine / Carmine / Cobalt / Muted | Pine / Carmine / Cobalt / Muted |

### 2.3 Tipografi & Hirarki Spasial
- **Font utama (`--font-sans`):** `IBM Plex Sans`, dengan `font-variant-numeric: tabular-nums lining-nums` wajib aktif pada seluruh kolom harga, kuantitas, notional, PnL, dan persentase.
- **Font teknis (`--font-mono`):** `IBM Plex Mono`, **hanya** digunakan di dalam detail teknis untuk `client_order_id` mentah (mis. `dca_ro_...`, `cls_...`), `order_id`, atau prefix API key.
- **Skala & Aturan:**
  - Hero figure (*Net equity*): `28px`, weight `600`, `letter-spacing: -0.02em`.
  - Section heading: `16px`, weight `600`, **sentence case** (`Active universe`, `Risk envelope`, `Execution tape`).
  - Body & tabel: `13.5px`, weight `400`–`500`, `line-height: 1.45`.
  - Header kolom & meta: `12px`, weight `500`, sentence case (bukan ALL-CAPS).
- **Radius & Elevasi:** `2px` pada badge/tag, `4px` pada kontrol/tombol/input, `6px` pada kontainer panel luar. Tidak ada `box-shadow` dekoratif.
- **Gerak (*Motion*):**
  - Tidak ada animasi masuk halaman (*fade/slide*).
  - Pulse latar `220ms` pada sel harga/PnL saat tick atau fill baru masuk.
  - Transisi buka/tutup inline drawer `180ms`.
  - Semua transisi dinonaktifkan saat `@media (prefers-reduced-motion: reduce)`.

### 2.4 Prinsip UX & Anti-Cliché
1. **Satu instrumen hero di atas, tanpa 4 kartu KPI:** *Exposure & Drawdown Horizon* menggabungkan Net Equity, Session PnL, rel `max_daily_drawdown_pct`, serta tombol `Pause entries` dan `Flatten all` dalam satu pita horizontal.
2. **Rata kiri teks, rata kanan angka:** Memastikan pemindaian vertikal tabel tidak melompat-lompat.
3. **Tanpa modal popup untuk inspeksi pair:** Klik baris di *Active Universe Matrix* membuka *inline drawer* tepat di bawah baris tersebut sehingga konteks tabel tetap terlihat.
4. **Konfirmasi inline dua langkah untuk aksi berisiko:** `Close position` dan `Flatten all` meminta konfirmasi eksplisit yang menyebut target (*"Close 0.15 ETHUSDT short at market"*), lalu mengunci tombol selama request diproses.
5. **Bahasa operator, bukan istilah kode internal:**
   - `TradingState::Disabled` → `"Entries paused"` (aksi: `"Pause entries"` / `"Resume entries"`).
   - CID `grid_...` / `dca_ro_...` / `trd_ro_...` / `cls_...` → diterjemahkan menjadi label manusia (`Grid`, `DCA take-profit (reduce-only)`, `Trend exit (reduce-only)`, `Manual close`), dengan CID asli tersimpan di tooltip/detail.
   - `RiskRefused` → pesan spesifik alasan penolakan (`"Blocked: position cap reached ($480 of $500 used)"`).

### 2.5 Wireframe & Spesifikasi 3 Route

```text
+---------------------------------------------------------------------------------------------------+
| binance-bot  [Testnet]  Spot WS: OK  Futures WS: OK (One-Way)  [Desk] History Config   [Dark mode]|
+---------------------------------------------------------------------------------------------------+
| EXPOSURE & DRAWDOWN HORIZON                                                                       |
| Net equity        Session PnL       Daily drawdown rail (limit 5.0%)          [ Pause entries ]   |
| $12,480.40        +$142.18 (+1.15%) [======|--------------------] 1.24% / 5%  [ Flatten all... ]  |
+---------------------------------------------------------------------------------------------------+
| ACTIVE UNIVERSE (68%)                                    | RISK ENVELOPE (32%)                    |
| Pair       Market   Source   Strategy   Pos     Unr. PnL | Order cap        $100 max              |
| -------------------------------------------------------- | Position cap     [====------] $210/$500|
| v BTCUSDT  Spot     Static   Grid       +0.004  +$12.40  | Open positions   [====------] 2 / 5    |
|   +----------------------------------------------------+ | Futures posture  3x Isolated  One-Way  |
|   | [Inline Pair Drawer]                               | +----------------------------------------+
|   | +------------------------------------------------+ | EXECUTION TAPE                           |
|   | | lightweight-charts (Candlestick + Grid levels) | | Filter: All  Fills  Blocks  System       |
|   | | 1m OHLCV + Buy/Sell PriceLines                 | |                                          |
|   | +------------------------------------------------+ | 05:42:11  Fill      BTCUSDT Buy 0.002    |
|   | Strategy state: Grid 0.5% x 3 levels               | 05:41:50  Blocked   SOLUSDT exceeds $500 |
|   | Resting orders:                                    | 05:40:00  Scanner   Added SOLUSDT Futures|
|   |   Buy  0.002 @ 94,120   Grid           [Cancel]    | 05:37:12  Sync      Futures UDS backfill |
|   |   Sell 0.002 @ 95,060   Grid           [Cancel]    |                                          |
|   | [Cancel pair orders]         [Close position...]   | Next scan in 2m 14s        [Scan now]  |
|   +----------------------------------------------------+                                          |
| > ETHUSDT  Futures  Static   Trend      -0.15   +$84.20                                           |
| > SOLUSDT  Futures  Scanner  Trend      Flat    $0.00                                             |
+---------------------------------------------------------------------------------------------------+
```

- **`/` (Desk):**
  - **Top Bar:** Badge `Testnet`/`Live`, status Spot WS & Futures WS, status Futures `One-Way` (atau peringatan jika belum terverifikasi), navigasi (`Desk`, `History`, `Config`), dan tombol toggle tema (`Dark mode` / `Light mode`).
  - **Exposure & Drawdown Horizon:** Net equity USDT, Session PnL, gauge drawdown harian terhadap `max_daily_drawdown_pct`, serta `Pause entries` / `Resume entries` dan `Flatten all...`.
  - **Active Universe Matrix + Inline Pair Drawer:** Daftar pair aktif (`Static`, `Scanner`, `Retained`), market (`Spot` / `Futures`), strategi aktif, posisi saat ini, mark/last price, dan unrealized PnL. Drawer inline memuat chart **`lightweight-charts`** dengan overlay sesuai strategi (`Trend`: Fast/Slow EMA + RSI; `Grid`: garis harga level buy/sell; `Smart DCA`: garis avg entry, next dip trigger, dan take-profit + status `step/max_steps` & sisa cooldown), daftar resting orders (termasuk status `CancelInFlight`), serta tombol `Cancel pair orders` dan `Close position...`.
  - **Right Rail:** *Risk Envelope* (`max_order_notional_usdt`, pemakaian `max_position_notional_usdt`, `open_positions / max_open_positions`, leverage & margin mode) dan *Execution Tape* real-time dengan filter (`All`, `Fills`, `Blocks`, `System`) plus hitung mundur scanner dan tombol `Scan now`.
- **`/history` (History):**
  - Ringkasan metrik sesi dari `barter::statistic` (`TearSheet`: total trades, win rate, profit factor, Sharpe/Sortino, max drawdown) dan tabel riwayat eksekusi/fills yang dapat difilter berdasarkan simbol, market, dan strategi.
- **`/config` (Configuration):**
  - Form terstruktur untuk `candle_interval_secs`, `static_pairs`, `[scanner]`, `[risk]`, dan `[strategies]` dengan validasi yang cerminan langsung dari `BotConfig::validate` di `src/config.rs` (konflik strategi per market, batas EMA/RSI `<= 200`, `grid_spacing_pct * grid_levels < 1`, pengingat Futures One-Way Mode).
  - Panel status kredensial bersifat **read-only** (menunjukkan metode autentikasi & status tersedia/tidak, tanpa pernah mengirim secret atau isi file PEM).

---

## 3. Arsitektur Backend Axum (Prioritas Implementasi Pertama)

Backend web berjalan tertanam (*embedded*) di proses Tokio yang sama dengan `UniverseSupervisor`, tanpa proses server terpisah.

### 3.1 Aktivasi & Keamanan Bawaan
- **CLI & Config:**
  - Flag baru opsional di `src/main.rs`: `--web` (default bind `127.0.0.1:8080`) atau `--web <ip:port>`.
  - Bagian opsional `[web]` di `BotConfig` (`enabled: bool`, `listen_addr: String`, `auth_token_env: Option<String>`). Jika tidak diaktifkan, perilaku headless CLI tetap 100% sama.
- **Aturan Keamanan (Fail-Closed):**
  - Default bind hanya loopback (`127.0.0.1:8080`).
  - Jika `listen_addr` bukan loopback (mis. `0.0.0.0:8080` atau IP LAN), server **wajib** memiliki `WEB_AUTH_TOKEN` non-kosong di environment; jika tidak ada, startup gagal eksplisit dengan pesan yang jelas.
  - Seluruh endpoint `/api/*` (kecuali `/api/health`) memeriksa header `Authorization: Bearer <token>` bila token aktif. Untuk `GET /api/ws`, autentikasi menggunakan header `Authorization` atau `Sec-WebSocket-Protocol` (hindari token di URL query bila memungkinkan).
  - **Zero-secret leak:** `api_secret`, `futures_api_secret`, `private_key_passphrase`, dan isi file PEM Ed25519 tidak pernah dimasukkan ke DTO manapun.
  - CORS ketat hanya diaktifkan pada build dev (atau flag eksplisit) untuk origin Vite (`http://127.0.0.1:5173` / `http://localhost:5173`).

### 3.2 Struktur Modul yang Diusulkan (`src/web/`)

```text
src/
 ├── main.rs              # tambah flag --web [addr]
 ├── config.rs            # opsional [web] config struct (backward-compatible)
 ├── supervisor.rs        # jembatan telemetry & control channel di tokio::select!
 └── web/
     ├── mod.rs           # router Axum, server bootstrap, graceful shutdown
     ├── auth.rs          # middleware Bearer token & pengecekan loopback
     ├── state.rs         # DashboardState (Arc<RwLock<...>>) & tick coalescer 250ms
     ├── dto.rs           # tipe JSON request/response & error envelope
     ├── routes.rs        # REST handlers (/api/snapshot, /api/candles, /api/control/*, /api/config, /api/history)
     └── ws.rs            # WebSocket upgrade handler & lagged-receiver resync
```

### 3.3 Jembatan ke `UniverseSupervisor`
Di dalam `UniverseSupervisor::run` (`src/supervisor.rs`), komunikasi backend web memakai tiga jalur bersih tanpa mengunci engine loop:
1. **`Arc<RwLock<DashboardState>>`:** Menyimpan snapshot terkini (`universe`, `positions`, `open_orders`, `risk_metrics`, `strategy_states`, `candles_cache` max 200 per instrumen, `tape_events` ring buffer, `connection_status`, `session_summary`).
2. **`broadcast::Sender<WsEvent>` + Coalescer 250ms:** Tick market data yang datang berfrekuensi tinggi dikumpulkan dan dipancarkan sebagai `tick_batch` setiap 250ms agar UI tidak tersendat. Event penting (`fill`, `order_update`, `risk_block`, `universe_reload`, `connection_status`) dipancarkan segera. Jika subscriber WebSocket tertinggal (`RecvError::Lagged`), server mengirim `resync_required` agar klien memanggil `GET /api/snapshot`.
3. **`mpsc::Sender<ControlCommand>`:** Perintah dari `POST /api/control/*` masuk ke cabang baru di `tokio::select!` dalam `UniverseSupervisor`:
   - `SetTradingState(bool)` → `system.trading_state(...)`
   - `CancelOrders { scope }` → `system.cancel_orders(...)`
   - `ClosePosition { scope }` → eksekusi market close / flatten sesuai `ClosePositionsStrategy`
   - `TriggerScan` → memicu scan `BinanceScanner` lebih cepat dari interval timer
   - `ReloadConfig(BotConfig)` → memicu reload engine dengan konfigurasi baru yang sudah tervalidasi.

### 3.4 Kontrak REST API

Seluruh error mengembalikan JSON terstandar dengan HTTP status yang sesuai (`400`, `401`, `404`, `409`, `422`, `500`):

```json
{
  "error": {
    "code": "INVALID_CONFIG",
    "message": "trend_fast_ema must be less than trend_slow_ema",
    "details": { "field": "strategies.trend_fast_ema" }
  }
}
```

#### Endpoints Read-Only
- **`GET /api/health`**  
  Mengembalikan `{ "status": "ok", "testnet": true, "trading_enabled": true, "uptime_secs": 1842 }`.
- **`GET /api/snapshot`**  
  Mengembalikan seluruh state *Desk* tanpa array 200 candle penuh (agar payload ringan saat reconnect):
  - `session`: `testnet`, `trading_enabled`, `started_at`, `next_scan_at`, `connections` (`spot_ws`, `futures_ws`, `futures_one_way_mode`).
  - `horizon`: `net_equity_usdt`, `session_pnl_usdt`, `session_pnl_pct`, `daily_drawdown_pct`, `max_daily_drawdown_pct`, `drawdown_breached`.
  - `risk`: `max_order_notional_usdt`, `position_notional_used_usdt`, `max_position_notional_usdt`, `open_positions_count`, `max_open_positions`, `futures_leverage`, `futures_isolated`.
  - `universe`: array instrumen aktif (`symbol`, `market`, `source` (`static`|`scanner`|`retained`), `strategies`, `last_price`, `position` (`side`, `qty`, `entry_price`, `unrealized_pnl`), `strategy_telemetry` (ringkasan EMA/RSI, Grid levels, atau Smart DCA step/cooldown), `open_orders` dengan `cid_label` yang sudah diterjemahkan).
  - `tape`: 100 event terbaru (`id`, `ts`, `category`: `fill`|`block`|`system`, `symbol`, `market`, `summary`, `detail`).
- **`GET /api/candles?symbol=BTCUSDT&market=spot&limit=200`**  
  Mengembalikan payload khusus untuk **`lightweight-charts`** saat operator membuka *inline drawer*:
  - `candles`: array `{ "time": <unix_secs>, "open": "94100.0", "high": "94250.0", "low": "94020.0", "close": "94210.0", "volume": "12.4" }`.
  - `overlays`:
    - Untuk `trend_momentum`: `fast_ema` (`[{ time, value }]`), `slow_ema` (`[{ time, value }]`), `rsi` (`number | null`).
    - Untuk `grid`: `levels` (`[{ price, side, active }]`).
    - Untuk `smart_dca`: `avg_entry`, `next_dip_price`, `take_profit_price`, `step`, `max_steps`, `cooldown_remaining_secs`.
- **`GET /api/history?symbol=&market=&strategy=&limit=100`**  
  Mengembalikan daftar fills/trades dan ringkasan `TearSheet` sesi (`total_trades`, `win_rate`, `profit_factor`, `sharpe_ratio`, `sortino_ratio`, `max_drawdown_pct`).
- **`GET /api/config`**  
  Mengembalikan `BotConfig` tersanitasi (tanpa secret/PEM) + `credentials_status` (`spot_auth_mode`, `futures_auth_mode`, `key_configured: bool`).

#### Endpoints Kontrol & Konfigurasi
- **`POST /api/control/trading-state`**  
  Body: `{ "enabled": false }` → `200 OK` `{ "trading_enabled": false }`.
- **`POST /api/control/cancel-orders`**  
  Body: `{ "scope": "all" }` atau `{ "scope": "pair", "symbol": "BTCUSDT", "market": "spot" }`.
- **`POST /api/control/close-position`**  
  Body: `{ "scope": "pair", "symbol": "ETHUSDT", "market": "futures", "confirm": true }` atau `{ "scope": "all", "confirm": true }`. Menolak dengan `400` jika `confirm != true`.
- **`POST /api/control/scan`**  
  Memicu rotasi scanner segera; mengembalikan `202 Accepted`.
- **`PUT /api/config`**  
  Body: objek konfigurasi terstruktur (atau TOML tervalidasi). Backend memvalidasi memakai `BotConfig::from_toml_str(...)`, mempertahankan kredensial rahasia dari config aktif, menulis file secara atomik (temp file + rename), lalu memicu graceful reload `UniverseSupervisor`.

### 3.5 Kontrak WebSocket (`GET /api/ws`)

Setiap pesan JSON menggunakan field `"type"`:
- `tick_batch`: `{ "type": "tick_batch", "ticks": [{ "symbol", "market", "last_price", "unrealized_pnl", "ts" }] }` (interval 250ms).
- `candle_update`: `{ "type": "candle_update", "symbol", "market", "candle": { ... }, "fast_ema", "slow_ema", "rsi" }`.
- `order_update`: `{ "type": "order_update", "symbol", "market", "order": { ... } }`.
- `fill`: `{ "type": "fill", "trade": { ... } }`.
- `position_update`: `{ "type": "position_update", "symbol", "market", "position": { ... } }`.
- `risk_block`: `{ "type": "risk_block", "symbol", "market", "reason", "ts" }`.
- `universe_reload`: `{ "type": "universe_reload", "added": [...], "removed": [...], "retained": [...] }`.
- `connection_status`: `{ "type": "connection_status", "spot_ws", "futures_ws", "futures_one_way_mode" }`.
- `trading_state_changed`: `{ "type": "trading_state_changed", "enabled": true }`.
- `resync_required`: `{ "type": "resync_required", "reason": "lagged" }`.

### 3.6 Urutan Milestone Implementasi Backend (Fase Berikutnya)
1. **Fase B1 — Pondasi & Read-Only API:** Tambah dependency `axum` (+ `tower-http` untuk dev CORS) di `Cargo.toml`, buat `src/web/dto.rs`, `src/web/state.rs`, `GET /api/health`, `GET /api/snapshot`, `GET /api/candles`, `GET /api/history`, `GET /api/config`, serta unit test serialisasi & redaksi secret.
2. **Fase B2 — WebSocket & Coalescer:** Implementasikan `src/web/ws.rs` + background coalescer 250ms untuk `tick_batch` dan penanganan `RecvError::Lagged` → `resync_required`.
3. **Fase B3 — Control Loop, Config Write & Auth:** Implementasikan `ControlCommand` di `UniverseSupervisor`, endpoint `POST /api/control/*`, `PUT /api/config` (validasi + tulis atomik + reload), dan middleware `src/web/auth.rs` (loopback check + `WEB_AUTH_TOKEN`).
4. **Fase B4 — Static Asset Embedding:** Integrasikan `rust-embed` setelah folder `web/dist/` tersedia agar binary `binance-bot` tetap tunggal saat produksi.

---

## 4. Arsitektur Frontend Svelte 5 + `lightweight-charts` (Tahap Setelah Backend)

Frontend dibangun sebagai **Svelte 5 + Vite SPA** (bukan SvelteKit SSR karena Axum sudah melayani HTTP/WS) di direktori `web/`:

```text
web/
 ├── index.html
 ├── package.json                 # svelte 5, vite, typescript, lightweight-charts
 └── src/
     ├── styles/tokens.css        # CSS custom properties Light (default) & Dark
     ├── lib/
     │   ├── theme.svelte.ts      # toggle terang/gelap + localStorage + prefers-color-scheme
     │   ├── api.ts               # typed REST client + normalisasi error envelope
     │   └── store.svelte.ts      # $state store + WS auto-reconnect + snapshot resync
     ├── components/
     │   ├── TopBar.svelte
     │   ├── ExposureHorizon.svelte
     │   ├── UniverseMatrix.svelte
     │   ├── StrategyDrawer.svelte
     │   ├── CandleChart.svelte   # wrapper lightweight-charts + ResizeObserver + sync tema
     │   ├── RiskEnvelope.svelte
     │   └── ExecutionTape.svelte
     └── routes/
         ├── DeskView.svelte
         ├── HistoryView.svelte
         └── ConfigView.svelte
```

- **Dev workflow:** `vite dev` dengan proxy `/api` dan `/api/ws` ke `http://127.0.0.1:8080`.
- **Produksi:** `npm run build` menghasilkan `web/dist/` yang di-embed ke binary Rust via `rust-embed`.
