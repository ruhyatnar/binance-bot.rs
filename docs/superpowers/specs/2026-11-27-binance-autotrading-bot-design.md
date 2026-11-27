# Binance Autotrading Bot (Rust) — Design Document

## 1. Intent & Why
Membangun autotrading bot Rust untuk **Binance Spot** dan **Binance USDⓈ-M Futures** yang mendukung:
- **Static & Dynamic (Trending) Pairs**: pair tetap + rotasi otomatis pair trending mengikuti pergerakan pasar.
- **Pluggable Multi-Strategy**: semua gaya trading (Trend Momentum, Grid, Smart DCA, dan ekstensi strategi kustom) bisa dipasang dan dijalankan bersamaan.
- **Hemat waktu & pemeliharaan**: memanfaatkan `vendors/barter-rs` sebagai core engine (tanpa memodifikasi kode vendor) dan `vendors/binance-connector-rust` untuk eksekusi live & market scanner.

## 2. Goals, Non-Goals, Anti-Goals
- **Goals**:
  - Mendukung mode `mock` (paper trading via `barter`'s `MockExecution`) dan `live` (Spot & USDⓈ-M Futures via `binance-connector-rust`) lewat 1 file konfigurasi `config.toml` + `.env`.
  - Menggunakan `barter-data` untuk live WebSocket market data (Binance Spot & Futures) dan `barter` `Engine` untuk order/position/risk/statistics.
  - Menyediakan `UniverseSupervisor` untuk scanning dynamic trending pairs secara periodik dengan *graceful reload* yang mempertahankan pair dengan posisi terbuka.
  - Menyediakan 3 strategi awal siap pakai (`TrendMomentum`, `Grid`, `SmartDca`) di balik trait bersama yang terhubung ke `barter::strategy::algo::AlgoStrategy`.
- **Non-Goals**:
  - Tidak memodifikasi isi `vendors/barter-rs` atau `vendors/binance-connector-rust`.
  - Tidak membangun Web UI/Dashboard pada fase awal (cukup structured logging via `tracing` + ringkasan performa `TearSheetGenerator`).
  - Tidak menargetkan ultra-low-latency HFT co-location / Coin-M Futures / Options pada fase awal.
- **Anti-Goals**:
  - Jangan pernah mengeksekusi order live secara tidak sengaja jika `mode = "mock"` atau API key kosong.
  - Jangan menutup paksa posisi terbuka secara membabi buta hanya karena pair keluar dari daftar trending saat reload.

## 3. Approaches Considered
1. **Custom Engine dari nol berbasis `binance-connector-rust`**
   - *Trade-off*: Kontrol penuh atas dynamic pairs, tetapi harus menulis ulang order manager, position accounting, risk engine, paper trading, dan tear sheet dari nol (boros waktu & token).
2. **`barter-rs` + `binance-connector-rust` Hybrid (Dipilih)**
   - *Trade-off*: Memakai 100% engine, market data, mock execution, dan risk manager bawaan `barter-rs` tanpa mengubah vendor. Kita hanya menulis:
     - Implementasi `ExecutionClient` untuk Binance Spot & USDⓈ-M Futures menggunakan `binance-sdk` (`ExecutionBuilder::add_live::<Client>` sudah tersedia di `barter-rs`).
     - `UniverseSupervisor` di luar `Engine` untuk mengelola rotasi `static + dynamic` pairs secara aman.
     - `StrategyRouter` + `CandleAggregator` di atas `AlgoStrategy` & `InstrumentDataState`.
   - *Alasan dipilih*: Paling cepat, hemat token, minim boilerplate, dan langsung punya paper trading + backtesting support.

## 4. Architecture & Components

Crate binary baru di root `/home/ruhyatnar/binance-bot.rs` (`Cargo.toml`, edition `2024`, resolver `3`), dengan path dependency ke:
- `vendors/barter-rs/{barter, barter-data, barter-execution, barter-instrument, barter-integration}`
- `vendors/binance-connector-rust` (`default-features = false, features = ["rustls-tls", "spot", "derivatives_trading_usds_futures"]`) — memakai `rustls-tls` agar seragam dengan `barter-rs`.

### 4.1 Modules
1. **`config`**: Membaca `config.toml` + `.env` (`BINANCE_API_KEY`, `BINANCE_API_SECRET`, `BINANCE_TESTNET`).
   - Pengaturan `mode` (`mock` / `live`), daftar `static_pairs` (Spot & Futures), parameter `scanner` (interval scan, min 24h quote volume, min % change, max dynamic pairs), parameter `risk` (max position notional, max open positions, stop-loss/take-profit, futures leverage & margin type), serta daftar strategi aktif per kategori pair.
2. **`scanner` (`UniverseSupervisor`)**:
   - Memanggil 24hr ticker Binance Spot & USDⓈ-M Futures via `binance-sdk`.
   - Memfilter pair USDT berdasarkan volume & momentum, lalu menggabungkan `static_pairs ∪ active_open_position_pairs ∪ top_N_dynamic_pairs`.
   - Membangun `IndexedInstruments` (termasuk metadata `InstrumentSpec` dari `exchangeInfo`: tick size, step size, min notional).
   - Jika universe berubah saat interval scan berikutnya, memicu *graceful shutdown* sesi `Engine` saat ini (tanpa melikuidasi posisi terbuka) dan memulai sesi `Engine` baru dengan universe terbaru.
3. **`execution` (`BinanceSpotClient` & `BinanceFuturesClient`)**:
   - Mengimplementasikan trait `barter_execution::client::ExecutionClient` (`ExchangeId::BinanceSpot` dan `ExchangeId::BinanceFuturesUsd`) menggunakan `binance-sdk`.
   - Menangani: `account_snapshot`, `account_stream` (User Data Stream WS), `open_order`, `cancel_order`, `fetch_balances`, `fetch_open_orders`, `fetch_trades`.
   - Untuk Futures: inisialisasi leverage & margin type (Isolated/Cross) otomatis saat startup untuk tiap pair aktif.
   - Didaftarkan ke `barter::execution::builder::ExecutionBuilder::add_live` (mode `live`) atau `ExecutionBuilder::add_mock` (mode `mock`).
4. **`market_data` (`BotInstrumentData`)**:
   - Implementasi `barter::engine::state::instrument::data::InstrumentDataState` yang menyimpan `DefaultInstrumentMarketData` + `CandleAggregator` (OHLCV rolling window dari trade stream) sehingga strategi berbasis indikator teknikal maupun orderbook sama-sama didukung.
5. **`strategy` (`StrategyRouter` + Pluggable Traits)**:
   - Mengimplementasikan `AlgoStrategy`, `ClosePositionsStrategy`, `OnDisconnectStrategy`, `OnTradingDisabled` milik `barter`.
   - Di dalamnya terdapat daftar strategi modular (`Box<dyn BotStrategy>`):
     - **`TrendMomentumStrategy`**: EMA fast/slow crossover + RSI filter + volume confirmation (default untuk dynamic/trending pairs di Spot & Futures).
     - **`GridStrategy`**: Jaring limit order buy/sell otomatis di sekitar harga referensi dengan spacing % (default untuk static/sideways pairs).
     - **`SmartDcaStrategy`**: Akumulasi bertahap saat harga turun % tertentu dari rata-rata entry dengan target TP global (default untuk Spot).
6. **`risk` (`BotRiskManager`)**:
   - Implementasi `barter::risk::RiskManager`: memvalidasi batas notional per order, max eksposur per pair, max total posisi aktif, serta proteksi drawdown harian.

## 5. Verification Strategy
- `cargo check` & `cargo test` untuk unit test: `CandleAggregator`, logika sinyal 3 strategi (`TrendMomentum`, `Grid`, `SmartDca`), `BotRiskManager`, dan `scanner` filter logic.
- Smoke test end-to-end dalam `mode = "mock"` menggunakan live Binance market stream (`barter-data`) + `MockExecution` bawaan `barter-rs` untuk membuktikan siklus lengkap: scan pairs → stream market data → generate orders → risk check → mock fill → tear sheet summary.

## 6. Decisions Left to the Builder
- Detail penamaan file internal di bawah `src/`.
- Struktur tepat dari `config.example.toml` dan `.env.example`.
- Detail formatting log `tracing` dan graceful Ctrl-C shutdown.
