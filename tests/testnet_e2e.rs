use barter::engine::state::builder::EngineStateBuilder;
use barter::engine::state::global::DefaultGlobalData;
use barter::engine::state::instrument::filter::InstrumentFilter;
use barter_execution::AccountEventKind;
use barter_execution::client::ExecutionClient;
use barter_execution::order::id::{ClientOrderId, StrategyId};
use barter_execution::order::request::{OrderRequestCancel, OrderRequestOpen, RequestCancel, RequestOpen};
use barter_execution::order::{OrderKey, OrderKind, TimeInForce};
use barter_instrument::Side;
use barter_instrument::asset::name::AssetNameExchange;
use barter_instrument::exchange::ExchangeId;
use barter_instrument::instrument::name::InstrumentNameExchange;
use binance_bot::config::{BotConfig, MarketKind, RiskConfig, ScannerConfig};
use binance_bot::execution::BinanceExecutionConfig;
use binance_bot::execution::futures::BinanceFuturesClient;
use binance_bot::execution::spot::BinanceSpotClient;
use binance_bot::market_data::BotInstrumentData;
use binance_bot::scanner::BinanceScanner;
use binance_bot::strategy::StrategyRouter;
use binance_bot::ws_market_stream::init_binance_ws_market_stream;
use chrono::{Duration, Utc};
use futures::StreamExt;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

fn env_non_empty(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

#[tokio::test]
#[ignore = "requires network and Binance Spot Testnet access"]
async fn test_testnet_signal_pair_discovery() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();
    dotenvy::dotenv().ok();

    let cfg = BotConfig {
        testnet: true,
        api_key: None,
        api_secret: None,
        private_key_path: None,
        private_key_passphrase: None,
        futures_api_key: None,
        futures_api_secret: None,
        static_pairs: Vec::new(),
        scanner: ScannerConfig {
            enabled: true,
            interval_secs: 300,
            min_quote_volume_usdt: dec!(100),
            min_abs_price_change_pct: dec!(0.1),
            max_dynamic_pairs: 5,
            markets: vec![MarketKind::Spot],
            dynamic_strategies: vec![
                "trend_momentum".into(),
                "grid".into(),
                "smart_dca".into(),
            ],
        },
        risk: RiskConfig {
            max_order_notional_usdt: dec!(20),
            max_position_notional_usdt: dec!(100),
            max_open_positions: 5,
            max_daily_drawdown_pct: dec!(5),
            futures_leverage: 3,
            futures_isolated: true,
        },
        candle_interval_secs: 60,
        strategies: Default::default(),
    };

    let scanner = BinanceScanner::new(true).expect("scanner init");
    let universe = scanner
        .scan_universe(&cfg, &[])
        .await
        .expect("scan_universe");
    println!("Discovered universe ({} pairs): {universe:?}", universe.len());
    assert!(!universe.is_empty(), "expected at least 1 trending Spot pair on Testnet");

    let filters = scanner.fetch_symbol_filters(&universe).await;
    let instruments = scanner
        .build_indexed_instruments(&universe)
        .await
        .expect("build_indexed_instruments");

    let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData::default(), |_| {
        BotInstrumentData::new(60)
    })
    .build();

    for inst in state.instruments.instruments_mut(&InstrumentFilter::None) {
        let sym = inst.instrument.name_exchange.name().to_string();
        let candles = scanner
            .fetch_recent_klines(&sym, MarketKind::Spot, 60, 50)
            .await;
        for c in candles {
            inst.data.candles.push_candle(c);
        }
    }

    let router = StrategyRouter::new(&universe, cfg.risk.max_order_notional_usdt, filters);
    let mut total_signals = 0usize;

    for inst in state.instruments.instruments(&InstrumentFilter::None) {
        let sym = inst.instrument.name_exchange.name();
        let last = inst.data.candles.last_price();
        let ema9 = inst.data.candles.ema(9);
        let ema21 = inst.data.candles.ema(21);
        let rsi14 = inst.data.candles.rsi(14);
        let sigs = router.evaluate_instrument(inst);
        println!(
            "Pair {sym}: candles={}, last={last:?}, ema9={ema9:?}, ema21={ema21:?}, rsi14={rsi14:?}, signals={}",
            inst.data.candles.candles().len(),
            sigs.len()
        );
        for s in &sigs {
            println!("  -> Signal: {:?} {:?} qty={} price={} strat={}", s.kind, s.side, s.quantity, s.price, s.strategy_id);
        }
        total_signals += sigs.len();
    }

    assert!(total_signals > 0, "expected at least 1 trading signal across discovered pairs");

    let mut ws_stream = init_binance_ws_market_stream(&instruments, true)
        .await
        .expect("init_binance_ws_market_stream");
    let first_event = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        ws_stream.next(),
    )
    .await
    .expect("WS market stream timed out waiting for signal pair event")
    .expect("WS market stream ended unexpectedly");
    println!("Received live WS market event for signal watchlist: {first_event:?}");
}

#[tokio::test]
#[ignore = "requires Binance Spot Testnet API key in .env"]
async fn test_testnet_manual_trade_lifecycle() {
    dotenvy::dotenv().ok();

    let api_key = std::env::var("BINANCE_API_KEY").expect("BINANCE_API_KEY in .env");
    let private_key_path = env_non_empty("BINANCE_PRIVATE_KEY_PATH");
    let api_secret = env_non_empty("BINANCE_API_SECRET");

    let exec_cfg = BinanceExecutionConfig {
        api_key,
        api_secret,
        private_key_path,
        private_key_passphrase: env_non_empty("BINANCE_PRIVATE_KEY_PASSPHRASE"),
        testnet: true,
        futures_leverage: 3,
        futures_isolated: true,
        symbols: vec!["BTCUSDT".into()],
    };

    let client = BinanceSpotClient::new(exec_cfg);
    let balances = client
        .fetch_balances(&[
            AssetNameExchange::new("usdt"),
            AssetNameExchange::new("btc"),
        ])
        .await
        .expect("fetch_balances");
    println!("Initial balances: {balances:?}");
    assert!(!balances.is_empty());

    let scanner = BinanceScanner::new(true).expect("scanner");
    let pair = vec![binance_bot::config::PairEntry {
        symbol: "BTCUSDT".into(),
        market: MarketKind::Spot,
        strategies: vec!["grid".into()],
    }];
    let filters = scanner.fetch_symbol_filters(&pair).await;
    let filter = filters
        .get(&("BTCUSDT".into(), MarketKind::Spot))
        .copied()
        .expect("BTCUSDT symbol filter");
    let klines = scanner
        .fetch_recent_klines("BTCUSDT", MarketKind::Spot, 60, 5)
        .await;
    let last_price = klines.last().expect("at least 1 kline").close;
    println!("BTCUSDT last_price={last_price}, filter={filter:?}");

    let inst = InstrumentNameExchange::new("BTCUSDT");
    let strat = StrategyId::new("manual_test");

    // 1. Manual Limit Buy (10% below market) + Cancel
    let limit_price = filter.round_price(last_price * dec!(0.90));
    let limit_qty = filter.floor_qty(dec!(20) / limit_price);
    let limit_cid = ClientOrderId::random();
    let limit_req = OrderRequestOpen::new(
        OrderKey::new(ExchangeId::BinanceSpot, &inst, strat.clone(), limit_cid.clone()),
        RequestOpen::new(
            Side::Buy,
            limit_price,
            limit_qty,
            OrderKind::Limit,
            TimeInForce::GoodUntilCancelled { post_only: false },
        ),
    );
    let limit_res = client.open_order(limit_req).await.expect("open_order response");
    let limit_open = limit_res.state.expect("Limit Buy should succeed on Spot Testnet");
    println!("Manual Limit Buy OK: order_id={}, price={limit_price}, qty={limit_qty}", limit_open.id);

    let open_orders = client
        .fetch_open_orders(&[inst.clone()])
        .await
        .expect("fetch_open_orders");
    assert!(
        open_orders.iter().any(|o| o.state.id == limit_open.id),
        "Limit Buy order should appear in fetch_open_orders"
    );

    let cancel_req = OrderRequestCancel::new(
        OrderKey::new(ExchangeId::BinanceSpot, &inst, strat.clone(), limit_cid),
        RequestCancel::new(Some(limit_open.id.clone())),
    );
    let cancel_res = client.cancel_order(cancel_req).await.expect("cancel_order response");
    let cancelled = cancel_res.state.expect("Cancel should succeed");
    println!("Manual Cancel OK: order_id={}", cancelled.id);

    // 2. Subscribe WS User Data Stream, then Market Buy (~20 USDT) -> check WS Trade + fetch_trades -> Market Sell
    let mut acct_stream = client
        .account_stream(
            &[
                AssetNameExchange::new("usdt"),
                AssetNameExchange::new("btc"),
            ],
            &[inst.clone()],
        )
        .await
        .expect("account_stream");

    let mkt_qty = filter.floor_qty(dec!(20) / last_price);
    let start_ts = Utc::now() - Duration::seconds(5);

    let buy_req = OrderRequestOpen::new(
        OrderKey::new(ExchangeId::BinanceSpot, &inst, strat.clone(), ClientOrderId::random()),
        RequestOpen::new(
            Side::Buy,
            last_price,
            mkt_qty,
            OrderKind::Market,
            TimeInForce::ImmediateOrCancel,
        ),
    );
    let buy_res = client.open_order(buy_req).await.expect("market buy response");
    let buy_open = buy_res.state.expect("Market Buy should succeed");
    println!("Manual Market Buy OK: order_id={}, filled={}", buy_open.id, buy_open.filled_quantity);
    assert!(buy_open.filled_quantity > Decimal::ZERO);

    let mut got_ws_trade = false;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout_at(deadline, acct_stream.next()).await {
            Ok(Some(ev)) => {
                if let AccountEventKind::Trade(tr) = ev.kind {
                    println!("WS User Data Stream Trade event: order_id={}, qty={}, price={}", tr.order_id, tr.quantity, tr.price);
                    if tr.order_id == buy_open.id {
                        got_ws_trade = true;
                        break;
                    }
                }
            }
            _ => break,
        }
    }
    assert!(got_ws_trade, "expected real-time WS Trade event on account_stream for Market Buy");

    let trades = client.fetch_trades(start_ts).await.expect("fetch_trades");
    println!("fetch_trades returned {} trades since start", trades.len());
    assert!(
        trades.iter().any(|t| t.order_id == buy_open.id),
        "Market Buy fill should be returned by fetch_trades"
    );

    let sell_req = OrderRequestOpen::new(
        OrderKey::new(ExchangeId::BinanceSpot, &inst, strat, ClientOrderId::random()),
        RequestOpen::new(
            Side::Sell,
            last_price,
            buy_open.filled_quantity,
            OrderKind::Market,
            TimeInForce::ImmediateOrCancel,
        ),
    );
    let sell_res = client.open_order(sell_req).await.expect("market sell response");
    let sell_open = sell_res.state.expect("Market Sell should succeed");
    println!("Manual Market Sell OK: order_id={}, filled={}", sell_open.id, sell_open.filled_quantity);
    assert!(sell_open.filled_quantity > Decimal::ZERO);
}

#[tokio::test]
#[ignore = "requires Binance Futures Testnet API key in .env"]
async fn test_testnet_futures_ws_lifecycle() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();
    dotenvy::dotenv().ok();

    let fut_key = env_non_empty("BINANCE_FUTURES_API_KEY");
    let fut_secret = env_non_empty("BINANCE_FUTURES_API_SECRET");
    let api_key = fut_key
        .clone()
        .or_else(|| env_non_empty("BINANCE_API_KEY"))
        .expect("BINANCE_FUTURES_API_KEY or BINANCE_API_KEY in .env");
    let api_secret = fut_secret.clone().or_else(|| env_non_empty("BINANCE_API_SECRET"));
    let (private_key_path, private_key_passphrase) = if fut_secret.is_some() {
        (None, None)
    } else {
        (
            env_non_empty("BINANCE_PRIVATE_KEY_PATH"),
            env_non_empty("BINANCE_PRIVATE_KEY_PASSPHRASE"),
        )
    };

    // 1. Futures scanner + WS market stream
    let fut_cfg = BotConfig {
        testnet: true,
        api_key: Some(api_key.clone()),
        api_secret: api_secret.clone(),
        private_key_path: private_key_path.clone(),
        private_key_passphrase: private_key_passphrase.clone(),
        futures_api_key: Some(api_key.clone()),
        futures_api_secret: api_secret.clone(),
        static_pairs: vec![binance_bot::config::PairEntry {
            symbol: "BTCUSDT".into(),
            market: MarketKind::Futures,
            strategies: vec!["trend_momentum".into(), "grid".into()],
        }],
        scanner: ScannerConfig {
            enabled: true,
            interval_secs: 300,
            min_quote_volume_usdt: dec!(1000),
            min_abs_price_change_pct: dec!(0.1),
            max_dynamic_pairs: 3,
            markets: vec![MarketKind::Futures],
            dynamic_strategies: vec!["trend_momentum".into(), "grid".into()],
        },
        risk: RiskConfig {
            max_order_notional_usdt: dec!(150),
            max_position_notional_usdt: dec!(300),
            max_open_positions: 4,
            max_daily_drawdown_pct: dec!(10),
            futures_leverage: 3,
            futures_isolated: true,
        },
        candle_interval_secs: 60,
        strategies: Default::default(),
    };

    let scanner = BinanceScanner::new(true).expect("scanner init");
    let universe = scanner
        .scan_universe(&fut_cfg, &[])
        .await
        .expect("futures scan_universe");
    println!("Futures universe ({} pairs): {universe:?}", universe.len());
    assert!(!universe.is_empty(), "expected non-empty Futures universe");

    let filters = scanner.fetch_symbol_filters(&universe).await;
    let instruments = scanner
        .build_indexed_instruments(&universe)
        .await
        .expect("build_indexed_instruments");

    let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData::default(), |_| {
        BotInstrumentData::new(60)
    })
    .build();
    for inst in state.instruments.instruments_mut(&InstrumentFilter::None) {
        let sym = inst.instrument.name_exchange.name().to_string();
        for c in scanner
            .fetch_recent_klines(&sym, MarketKind::Futures, 60, 50)
            .await
        {
            inst.data.candles.push_candle(c);
        }
    }
    let router = StrategyRouter::new(&universe, fut_cfg.risk.max_order_notional_usdt, filters.clone());
    for inst in state.instruments.instruments(&InstrumentFilter::None) {
        let sigs = router.evaluate_instrument(inst);
        println!(
            "Futures pair {}: candles={}, signals={}",
            inst.instrument.name_exchange.name(),
            inst.data.candles.candles().len(),
            sigs.len()
        );
    }

    let btc_idx = instruments
        .instruments()
        .iter()
        .find(|k| k.value.name_exchange.name().eq_ignore_ascii_case("BTCUSDT"))
        .map(|k| k.key)
        .expect("BTCUSDT in instruments");

    let mut ws_stream = init_binance_ws_market_stream(&instruments, true)
        .await
        .expect("init_binance_ws_market_stream futures");
    let mut ws_btc_price: Option<Decimal> = None;
    let ws_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while tokio::time::Instant::now() < ws_deadline {
        let Ok(Some(ev)) = tokio::time::timeout_at(ws_deadline, ws_stream.next()).await else {
            break;
        };
        if let barter_data::streams::reconnect::Event::Item(m) = ev {
            if m.instrument == btc_idx {
                match &m.kind {
                    barter_data::event::DataKind::OrderBookL1(l1) => {
                        if let Some(p) = l1.best_bid.as_ref().map(|b| b.price) {
                            println!("Received live Futures WS L1 for BTCUSDT: {p}");
                            ws_btc_price = Some(p);
                            break;
                        }
                    }
                    barter_data::event::DataKind::Trade(t) => {
                        if let Ok(p) = Decimal::try_from(t.price) {
                            println!("Received live Futures WS Trade for BTCUSDT: {p}");
                            ws_btc_price = Some(p);
                            break;
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    assert!(ws_btc_price.is_some(), "expected live Futures WS price for BTCUSDT");

    // 2. Futures WS execution & WS User Data Stream on BTCUSDT
    let exec_cfg = BinanceExecutionConfig {
        api_key,
        api_secret,
        private_key_path,
        private_key_passphrase,
        testnet: true,
        futures_leverage: 3,
        futures_isolated: true,
        symbols: vec!["BTCUSDT".into()],
    };
    let client = BinanceFuturesClient::new(exec_cfg);
    match client.configure_instrument_leverage("BTCUSDT").await {
        Ok(()) => println!("Futures leverage configured OK"),
        Err(err) => println!("Futures leverage response (non-fatal if already set): {err:?}"),
    }

    let balances = client
        .fetch_balances(&[AssetNameExchange::new("usdt")])
        .await
        .expect("futures fetch_balances via WS");
    println!("Futures initial balances: {balances:?}");
    assert!(!balances.is_empty());

    let filter = filters
        .get(&("BTCUSDT".into(), MarketKind::Futures))
        .copied()
        .unwrap_or(binance_bot::scanner::SymbolFilter {
            tick_size: dec!(0.1),
            step_size: dec!(0.001),
            min_notional: dec!(50),
        });
    let last_price = match ws_btc_price {
        Some(p) => p,
        None => scanner
            .fetch_recent_klines("BTCUSDT", MarketKind::Futures, 60, 5)
            .await
            .last()
            .expect("at least 1 futures kline")
            .close,
    };
    let notional = filter.min_notional.max(dec!(120));
    println!("Futures BTCUSDT last_price={last_price}, filter={filter:?}, test_notional={notional}");

    let inst = InstrumentNameExchange::new("BTCUSDT");
    let strat = StrategyId::new("futures_manual_test");

    // Limit Buy (10% below market) + Cancel via Futures WS API
    let limit_price = filter.round_price(last_price * dec!(0.90));
    let limit_qty = filter.floor_qty(notional / limit_price);
    let limit_cid = ClientOrderId::random();
    let limit_req = OrderRequestOpen::new(
        OrderKey::new(ExchangeId::BinanceFuturesUsd, &inst, strat.clone(), limit_cid.clone()),
        RequestOpen::new(
            Side::Buy,
            limit_price,
            limit_qty,
            OrderKind::Limit,
            TimeInForce::GoodUntilCancelled { post_only: false },
        ),
    );
    let limit_res = client.open_order(limit_req).await.expect("futures open_order response");
    let limit_open = limit_res.state.expect("Futures Limit Buy should succeed");
    println!("Futures Limit Buy OK: order_id={}, price={limit_price}, qty={limit_qty}", limit_open.id);

    fn is_testnet_ip_ban(err: &impl std::fmt::Display) -> bool {
        let msg = err.to_string().to_lowercase();
        msg.contains("banned until") || msg.contains("too many requests")
    }

    let limit_oid: i64 = limit_open
        .id
        .0
        .parse()
        .expect("numeric Futures order_id");
    let ws_status_res = client.query_order_ws("BTCUSDT", limit_oid).await;
    let open_orders_res = client.fetch_open_orders(&[inst.clone()]).await;

    // Always cancel the Limit Buy order before asserting query results so Testnet stays clean.
    let cancel_req = OrderRequestCancel::new(
        OrderKey::new(ExchangeId::BinanceFuturesUsd, &inst, strat.clone(), limit_cid),
        RequestCancel::new(Some(limit_open.id.clone())),
    );
    let cancel_res = client.cancel_order(cancel_req).await.expect("futures cancel_order response");
    let cancelled = cancel_res.state.expect("Futures Cancel should succeed");
    println!("Futures Cancel OK: order_id={}", cancelled.id);

    let ws_status = ws_status_res.expect("futures WS query_order");
    println!("Futures WS query_order status: {ws_status:?}");
    assert!(
        matches!(ws_status.as_deref(), Some("NEW") | Some("PARTIALLY_FILLED")),
        "expected NEW or PARTIALLY_FILLED from Futures WS query_order, got {ws_status:?}"
    );
    match open_orders_res {
        Ok(open_orders) => {
            assert!(open_orders.iter().any(|o| o.state.id == limit_open.id));
        }
        Err(err) if is_testnet_ip_ban(&err) => {
            println!("Skipping REST fetch_open_orders check due to Testnet IP ban: {err}");
        }
        Err(err) => panic!("futures fetch_open_orders: {err:?}"),
    }

    // Subscribe Futures WS User Data Stream -> Market Buy -> WS Trade -> Market Sell -> fetch_trades
    let mut acct_stream = client
        .account_stream(&[AssetNameExchange::new("usdt")], &[inst.clone()])
        .await
        .expect("futures account_stream");
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    let mkt_qty = filter.floor_qty(notional / last_price);
    let start_ts = Utc::now() - Duration::seconds(5);
    let buy_req = OrderRequestOpen::new(
        OrderKey::new(ExchangeId::BinanceFuturesUsd, &inst, strat.clone(), ClientOrderId::random()),
        RequestOpen::new(
            Side::Buy,
            last_price,
            mkt_qty,
            OrderKind::Market,
            TimeInForce::ImmediateOrCancel,
        ),
    );
    let (buy_order_id, buy_filled) = match client.open_order(buy_req).await {
        Some(buy_res) => {
            let buy_open = buy_res.state.expect("Futures Market Buy should succeed");
            println!(
                "Futures Market Buy OK: order_id={}, qty={mkt_qty}, filled={}",
                buy_open.id, buy_open.filled_quantity
            );
            (Some(buy_open.id), buy_open.filled_quantity)
        }
        None => {
            println!("Futures Market Buy already finalized via WS UDS (qty={mkt_qty})");
            (None, mkt_qty)
        }
    };

    let mut got_ws_trade = false;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout_at(deadline, acct_stream.next()).await {
            Ok(Some(ev)) => {
                if let AccountEventKind::Trade(tr) = ev.kind {
                    println!("Futures WS User Data Stream Trade event: order_id={}, qty={}, price={}", tr.order_id, tr.quantity, tr.price);
                    let matches_order = buy_order_id
                        .as_ref()
                        .map(|id| tr.order_id == *id)
                        .unwrap_or(tr.instrument == inst && tr.side == Side::Buy);
                    if matches_order {
                        got_ws_trade = true;
                        break;
                    }
                }
            }
            _ => break,
        }
    }

    // Always close the Market Buy position before asserting on got_ws_trade.
    let sell_qty = if buy_filled > Decimal::ZERO {
        buy_filled
    } else {
        mkt_qty
    };
    let sell_req = OrderRequestOpen::new(
        OrderKey::new(ExchangeId::BinanceFuturesUsd, &inst, strat, ClientOrderId::random()),
        RequestOpen::new(
            Side::Sell,
            last_price,
            sell_qty,
            OrderKind::Market,
            TimeInForce::ImmediateOrCancel,
        ),
    );
    match client.open_order(sell_req).await {
        Some(sell_res) => {
            let sell_open = sell_res.state.expect("Futures Market Sell should succeed");
            println!(
                "Futures Market Sell OK: order_id={}, qty={sell_qty}, filled={}",
                sell_open.id, sell_open.filled_quantity
            );
        }
        None => {
            println!("Futures Market Sell already finalized via WS UDS (qty={sell_qty})");
        }
    }

    assert!(got_ws_trade, "expected real-time Futures WS Trade event on account_stream");

    match client.fetch_trades(start_ts).await {
        Ok(trades) => {
            println!("Futures fetch_trades returned {} trades since start", trades.len());
            if let Some(id) = buy_order_id {
                assert!(trades.iter().any(|t| t.order_id == id));
            } else {
                assert!(!trades.is_empty());
            }
        }
        Err(err) if is_testnet_ip_ban(&err) => {
            println!("Skipping REST fetch_trades check due to Testnet IP ban: {err}");
        }
        Err(err) => panic!("futures fetch_trades: {err:?}"),
    }
}
