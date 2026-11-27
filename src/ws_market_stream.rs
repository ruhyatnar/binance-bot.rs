use anyhow::Result;
use barter_data::{
    books::Level,
    event::{DataKind, MarketEvent},
    streams::{consumer::MarketStreamEvent, reconnect::Event as ReconnectEvent},
    subscription::{book::OrderBookL1, trade::PublicTrade},
};
use barter_instrument::{
    Side,
    exchange::ExchangeId,
    index::IndexedInstruments,
    instrument::{InstrumentIndex, kind::InstrumentKind},
};
use binance_sdk::{
    config::ConfigurationWebsocketStreams,
    derivatives_trading_usds_futures::{
        DerivativesTradingUsdsFuturesWsStreams,
        websocket_streams::{
            AggregateTradeStreamsParams, AggregateTradeStreamsResponse,
            IndividualSymbolBookTickerStreamsParams, IndividualSymbolBookTickerStreamsResponse,
            WebsocketStreams as FuturesWsStreams,
        },
    },
    models::WebsocketStreamsConnectConfig,
    spot::{
        SpotWsStreams,
        websocket_streams::{
            AggTradeParams, AggTradeResponse, BookTickerParams, BookTickerResponse,
            WebsocketStreams as SpotWsStreamsClient,
        },
    },
};
use chrono::{DateTime, Utc};
use futures::stream::BoxStream;
use rust_decimal::Decimal;
use std::any::Any;
use std::str::FromStr;
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tracing::{debug, info, warn};

fn parse_level(price: Option<&str>, amount: Option<&str>) -> Option<Level> {
    let p = Decimal::from_str(price?).ok()?;
    let a = Decimal::from_str(amount?).ok()?;
    if p <= Decimal::ZERO || a < Decimal::ZERO {
        return None;
    }
    Some(Level::new(p, a))
}

fn build_trade_event(
    exchange: ExchangeId,
    idx: InstrumentIndex,
    price: Option<&str>,
    amount: Option<&str>,
    trade_id: Option<i64>,
    ts_ms: Option<i64>,
    is_maker: Option<bool>,
) -> Option<MarketStreamEvent<InstrumentIndex, DataKind>> {
    let price: f64 = price?.parse().ok()?;
    let amount: f64 = amount?.parse().ok()?;
    if !price.is_finite() || price <= 0.0 || !amount.is_finite() || amount < 0.0 {
        return None;
    }
    let time_exchange = ts_ms
        .and_then(DateTime::from_timestamp_millis)
        .unwrap_or_else(Utc::now);
    let side = if is_maker == Some(true) {
        Side::Sell
    } else {
        Side::Buy
    };
    Some(ReconnectEvent::Item(MarketEvent {
        time_exchange,
        time_received: Utc::now(),
        exchange,
        instrument: idx,
        kind: DataKind::Trade(PublicTrade {
            id: trade_id.map(|v| v.to_string()).unwrap_or_default(),
            price,
            amount,
            side,
        }),
    }))
}

fn build_book_ticker_event(
    exchange: ExchangeId,
    idx: InstrumentIndex,
    bid_p: Option<&str>,
    bid_q: Option<&str>,
    ask_p: Option<&str>,
    ask_q: Option<&str>,
    ts_ms: Option<i64>,
) -> Option<MarketStreamEvent<InstrumentIndex, DataKind>> {
    let best_bid = parse_level(bid_p, bid_q);
    let best_ask = parse_level(ask_p, ask_q);
    if best_bid.is_none() && best_ask.is_none() {
        return None;
    }
    let time_exchange = ts_ms
        .and_then(DateTime::from_timestamp_millis)
        .unwrap_or_else(Utc::now);
    Some(ReconnectEvent::Item(MarketEvent {
        time_exchange,
        time_received: Utc::now(),
        exchange,
        instrument: idx,
        kind: DataKind::OrderBookL1(OrderBookL1 {
            last_update_time: time_exchange,
            best_bid,
            best_ask,
        }),
    }))
}

pub fn spot_agg_trade_to_event(
    idx: InstrumentIndex,
    msg: &AggTradeResponse,
) -> Option<MarketStreamEvent<InstrumentIndex, DataKind>> {
    build_trade_event(
        ExchangeId::BinanceSpot,
        idx,
        msg.p.as_deref(),
        msg.q.as_deref(),
        msg.a,
        msg.t_uppercase.or(msg.e_uppercase),
        msg.m,
    )
}

pub fn spot_book_ticker_to_event(
    idx: InstrumentIndex,
    msg: &BookTickerResponse,
) -> Option<MarketStreamEvent<InstrumentIndex, DataKind>> {
    build_book_ticker_event(
        ExchangeId::BinanceSpot,
        idx,
        msg.b.as_deref(),
        msg.b_uppercase.as_deref(),
        msg.a.as_deref(),
        msg.a_uppercase.as_deref(),
        None,
    )
}

pub fn futures_agg_trade_to_event(
    idx: InstrumentIndex,
    msg: &AggregateTradeStreamsResponse,
) -> Option<MarketStreamEvent<InstrumentIndex, DataKind>> {
    build_trade_event(
        ExchangeId::BinanceFuturesUsd,
        idx,
        msg.p.as_deref(),
        msg.q.as_deref(),
        msg.a,
        msg.t_uppercase.or(msg.e_uppercase),
        msg.m,
    )
}

pub fn futures_book_ticker_to_event(
    idx: InstrumentIndex,
    msg: &IndividualSymbolBookTickerStreamsResponse,
) -> Option<MarketStreamEvent<InstrumentIndex, DataKind>> {
    build_book_ticker_event(
        ExchangeId::BinanceFuturesUsd,
        idx,
        msg.b.as_deref(),
        msg.b_uppercase.as_deref(),
        msg.a.as_deref(),
        msg.a_uppercase.as_deref(),
        msg.t_uppercase.or(msg.e_uppercase),
    )
}

async fn subscribe_spot_streams(
    spot_pairs: &[(InstrumentIndex, String)],
    testnet: bool,
    tx: &mpsc::UnboundedSender<MarketStreamEvent<InstrumentIndex, DataKind>>,
    sub_id: &mut u32,
) -> Result<(SpotWsStreamsClient, Vec<Box<dyn Any + Send>>)> {
    let conf = ConfigurationWebsocketStreams::builder().build()?;
    let handle = if testnet {
        SpotWsStreams::testnet(conf)
    } else {
        SpotWsStreams::production(conf)
    };
    let streams: Vec<String> = spot_pairs
        .iter()
        .flat_map(|(_, s)| {
            let l = s.to_lowercase();
            [format!("{l}@aggTrade"), format!("{l}@bookTicker")]
        })
        .collect();
    let client = handle
        .connect_with_config(WebsocketStreamsConnectConfig { streams, mode: None })
        .await?;
    let mut keep_streams: Vec<Box<dyn Any + Send>> = Vec::new();
    for (i, (idx, sym)) in spot_pairs.iter().enumerate() {
        if i > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(260)).await;
        }
        let lower = sym.to_lowercase();
        let id_t = {
            let id = *sub_id;
            *sub_id += 1;
            id.to_string()
        };
        let trade_stream = client
            .agg_trade(AggTradeParams::builder(lower.clone()).id(id_t).build()?)
            .await?;
        let tx_t = tx.clone();
        let idx_t = *idx;
        trade_stream.on_message(move |msg| {
            if let Some(ev) = spot_agg_trade_to_event(idx_t, &msg) {
                let _ = tx_t.send(ev);
            }
        });
        keep_streams.push(Box::new(trade_stream));

        tokio::time::sleep(std::time::Duration::from_millis(260)).await;
        let id_b = {
            let id = *sub_id;
            *sub_id += 1;
            id.to_string()
        };
        let book_stream = client
            .book_ticker(BookTickerParams::builder(lower).id(id_b).build()?)
            .await?;
        let tx_b = tx.clone();
        let idx_b = *idx;
        book_stream.on_message(move |msg| {
            if let Some(ev) = spot_book_ticker_to_event(idx_b, &msg) {
                let _ = tx_b.send(ev);
            }
        });
        keep_streams.push(Box::new(book_stream));
    }
    Ok((client, keep_streams))
}

async fn subscribe_futures_streams(
    futures_pairs: &[(InstrumentIndex, String)],
    testnet: bool,
    tx: &mpsc::UnboundedSender<MarketStreamEvent<InstrumentIndex, DataKind>>,
    sub_id: &mut u32,
) -> Result<(FuturesWsStreams, Vec<Box<dyn Any + Send>>)> {
    let conf = ConfigurationWebsocketStreams::builder().build()?;
    let handle = if testnet {
        DerivativesTradingUsdsFuturesWsStreams::testnet(conf)
    } else {
        DerivativesTradingUsdsFuturesWsStreams::production(conf)
    };
    let streams: Vec<String> = futures_pairs
        .iter()
        .flat_map(|(_, s)| {
            let l = s.to_lowercase();
            [format!("{l}@aggTrade"), format!("{l}@bookTicker")]
        })
        .collect();
    let client = handle
        .connect_with_config(WebsocketStreamsConnectConfig { streams, mode: None })
        .await?;
    let mut keep_streams: Vec<Box<dyn Any + Send>> = Vec::new();
    for (i, (idx, sym)) in futures_pairs.iter().enumerate() {
        if i > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(260)).await;
        }
        let lower = sym.to_lowercase();
        let id_t = {
            let id = *sub_id;
            *sub_id += 1;
            id.to_string()
        };
        let trade_stream = client
            .aggregate_trade_streams(
                AggregateTradeStreamsParams::builder(lower.clone())
                    .id(id_t)
                    .build()?,
            )
            .await?;
        let tx_t = tx.clone();
        let idx_t = *idx;
        trade_stream.on_message(move |msg| {
            if let Some(ev) = futures_agg_trade_to_event(idx_t, &msg) {
                let _ = tx_t.send(ev);
            }
        });
        keep_streams.push(Box::new(trade_stream));

        tokio::time::sleep(std::time::Duration::from_millis(260)).await;
        let id_b = {
            let id = *sub_id;
            *sub_id += 1;
            id.to_string()
        };
        let book_stream = client
            .individual_symbol_book_ticker_streams(
                IndividualSymbolBookTickerStreamsParams::builder(lower)
                    .id(id_b)
                    .build()?,
            )
            .await?;
        let tx_b = tx.clone();
        let idx_b = *idx;
        book_stream.on_message(move |msg| {
            if let Some(ev) = futures_book_ticker_to_event(idx_b, &msg) {
                let _ = tx_b.send(ev);
            }
        });
        keep_streams.push(Box::new(book_stream));
    }
    Ok((client, keep_streams))
}

fn should_attempt_reconnect(
    has_pairs: bool,
    is_connected: bool,
    next_retry_at: Option<tokio::time::Instant>,
    now: tokio::time::Instant,
) -> bool {
    if !has_pairs || is_connected {
        return false;
    }
    next_retry_at.map(|t| now >= t).unwrap_or(true)
}

fn next_backoff_secs(current: u64) -> u64 {
    (current * 2).min(30)
}

pub async fn init_binance_ws_market_stream(
    instruments: &IndexedInstruments,
    testnet: bool,
) -> Result<BoxStream<'static, MarketStreamEvent<InstrumentIndex, DataKind>>> {
    let mut spot_pairs: Vec<(InstrumentIndex, String)> = Vec::new();
    let mut futures_pairs: Vec<(InstrumentIndex, String)> = Vec::new();

    for keyed in instruments.instruments() {
        let idx = keyed.key;
        let sym = keyed.value.name_exchange.name().to_string();
        match keyed.value.kind {
            InstrumentKind::Perpetual(_) => futures_pairs.push((idx, sym)),
            _ => spot_pairs.push((idx, sym)),
        }
    }

    let (tx, rx) = mpsc::unbounded_channel();
    let mut sub_id: u32 = 1;

    let mut spot_state = if !spot_pairs.is_empty() {
        Some(subscribe_spot_streams(&spot_pairs, testnet, &tx, &mut sub_id).await?)
    } else {
        None
    };

    let mut futures_state = if !futures_pairs.is_empty() {
        Some(subscribe_futures_streams(&futures_pairs, testnet, &tx, &mut sub_id).await?)
    } else {
        None
    };

    info!(
        spot_pairs = ?spot_pairs.iter().map(|(_, s)| s.as_str()).collect::<Vec<_>>(),
        futures_pairs = ?futures_pairs.iter().map(|(_, s)| s.as_str()).collect::<Vec<_>>(),
        testnet,
        "subscribed Binance WS streams for signal/watchlist pairs"
    );

    tokio::spawn(async move {
        let mut health = tokio::time::interval(std::time::Duration::from_secs(5));
        health.tick().await;
        let mut spot_backoff = 2u64;
        let mut futures_backoff = 2u64;
        let mut spot_next_retry: Option<tokio::time::Instant> = None;
        let mut futures_next_retry: Option<tokio::time::Instant> = None;

        loop {
            tokio::select! {
                _ = tx.closed() => break,
                _ = health.tick() => {
                    let now = tokio::time::Instant::now();
                    let spot_connected = match spot_state.as_ref() {
                        Some((c, _)) => c.is_connected().await,
                        None => false,
                    };
                    if should_attempt_reconnect(!spot_pairs.is_empty(), spot_connected, spot_next_retry, now) {
                        if let Some((old_c, _)) = spot_state.take() {
                            warn!("Spot WS market stream disconnected, reconnecting...");
                            let _ = tx.send(ReconnectEvent::Reconnecting(ExchangeId::BinanceSpot));
                            let _ = old_c.disconnect().await;
                        }
                        match subscribe_spot_streams(&spot_pairs, testnet, &tx, &mut sub_id).await {
                            Ok(next) => {
                                spot_state = Some(next);
                                spot_backoff = 2;
                                spot_next_retry = None;
                                info!("Spot WS market stream reconnected");
                            }
                            Err(err) => {
                                warn!(?err, backoff_secs = spot_backoff, "Spot WS market stream reconnect failed");
                                spot_next_retry = Some(tokio::time::Instant::now() + std::time::Duration::from_secs(spot_backoff));
                                spot_backoff = next_backoff_secs(spot_backoff);
                            }
                        }
                    }

                    let futures_connected = match futures_state.as_ref() {
                        Some((c, _)) => c.is_connected().await,
                        None => false,
                    };
                    if should_attempt_reconnect(!futures_pairs.is_empty(), futures_connected, futures_next_retry, now) {
                        if let Some((old_c, _)) = futures_state.take() {
                            warn!("Futures WS market stream disconnected, reconnecting...");
                            let _ = tx.send(ReconnectEvent::Reconnecting(ExchangeId::BinanceFuturesUsd));
                            let _ = old_c.disconnect().await;
                        }
                        match subscribe_futures_streams(&futures_pairs, testnet, &tx, &mut sub_id).await {
                            Ok(next) => {
                                futures_state = Some(next);
                                futures_backoff = 2;
                                futures_next_retry = None;
                                info!("Futures WS market stream reconnected");
                            }
                            Err(err) => {
                                warn!(?err, backoff_secs = futures_backoff, "Futures WS market stream reconnect failed");
                                futures_next_retry = Some(tokio::time::Instant::now() + std::time::Duration::from_secs(futures_backoff));
                                futures_backoff = next_backoff_secs(futures_backoff);
                            }
                        }
                    }
                }
            }
        }
        if let Some((c, _)) = spot_state {
            let _ = c.disconnect().await;
        }
        if let Some((c, _)) = futures_state {
            let _ = c.disconnect().await;
        }
        debug!("Binance WS watchlist market streams disconnected");
    });

    Ok(Box::pin(UnboundedReceiverStream::new(rx)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn test_spot_agg_trade_to_event() {
        let idx = InstrumentIndex(0);
        let msg = AggTradeResponse {
            s: Some("BTCUSDT".into()),
            a: Some(12345),
            p: Some("65000.5".into()),
            q: Some("0.01".into()),
            t_uppercase: Some(1_700_000_000_000),
            m: Some(true),
            ..Default::default()
        };
        let ev = spot_agg_trade_to_event(idx, &msg).expect("should parse aggTrade");
        match ev {
            ReconnectEvent::Item(m) => {
                assert_eq!(m.exchange, ExchangeId::BinanceSpot);
                assert_eq!(m.instrument, idx);
                match m.kind {
                    DataKind::Trade(t) => {
                        assert_eq!(t.id, "12345");
                        assert_eq!(t.side, Side::Sell);
                        assert!((t.price - 65000.5).abs() < 1e-6);
                        assert!((t.amount - 0.01).abs() < 1e-6);
                    }
                    other => panic!("unexpected DataKind: {other:?}"),
                }
            }
            other => panic!("unexpected event: {other:?}"),
        }

        for bad in ["NaN", "inf", "-inf"] {
            let mut bad_msg = msg.clone();
            bad_msg.p = Some(bad.into());
            assert!(spot_agg_trade_to_event(idx, &bad_msg).is_none());
        }
    }

    #[test]
    fn test_spot_book_ticker_to_event() {
        let idx = InstrumentIndex(1);
        let msg = BookTickerResponse {
            s: Some("SOLUSDT".into()),
            b: Some("150.10".into()),
            b_uppercase: Some("10.0".into()),
            a: Some("150.20".into()),
            a_uppercase: Some("8.5".into()),
            u: Some(99),
        };
        let ev = spot_book_ticker_to_event(idx, &msg).expect("should parse bookTicker");
        match ev {
            ReconnectEvent::Item(m) => match m.kind {
                DataKind::OrderBookL1(l1) => {
                    assert_eq!(l1.best_bid.unwrap().price, dec!(150.10));
                    assert_eq!(l1.best_ask.unwrap().price, dec!(150.20));
                }
                other => panic!("unexpected DataKind: {other:?}"),
            },
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn test_futures_agg_trade_and_book_ticker_to_event() {
        let idx = InstrumentIndex(2);
        let trade_msg = AggregateTradeStreamsResponse {
            s: Some("ETHUSDT".into()),
            a: Some(555),
            p: Some("3200.25".into()),
            q: Some("1.5".into()),
            t_uppercase: Some(1_700_000_000_000),
            m: Some(false),
            ..Default::default()
        };
        let ev_t = futures_agg_trade_to_event(idx, &trade_msg).expect("futures aggTrade");
        match ev_t {
            ReconnectEvent::Item(m) => {
                assert_eq!(m.exchange, ExchangeId::BinanceFuturesUsd);
                match m.kind {
                    DataKind::Trade(t) => assert_eq!(t.side, Side::Buy),
                    other => panic!("unexpected DataKind: {other:?}"),
                }
            }
            other => panic!("unexpected event: {other:?}"),
        }

        let book_msg = IndividualSymbolBookTickerStreamsResponse {
            s: Some("ETHUSDT".into()),
            b: Some("3200.10".into()),
            b_uppercase: Some("5.0".into()),
            a: Some("3200.20".into()),
            a_uppercase: Some("4.0".into()),
            t_uppercase: Some(1_700_000_000_100),
            ..Default::default()
        };
        let ev_b = futures_book_ticker_to_event(idx, &book_msg).expect("futures bookTicker");
        match ev_b {
            ReconnectEvent::Item(m) => {
                assert_eq!(m.exchange, ExchangeId::BinanceFuturesUsd);
                match m.kind {
                    DataKind::OrderBookL1(l1) => {
                        assert_eq!(l1.best_bid.unwrap().price, dec!(3200.10));
                        assert_eq!(l1.best_ask.unwrap().price, dec!(3200.20));
                    }
                    other => panic!("unexpected DataKind: {other:?}"),
                }
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn test_reconnect_retries_when_state_none_and_respects_backoff() {
        let now = tokio::time::Instant::now();
        // When state is None (is_connected = false) and has_pairs = true, must retry immediately if no timer
        assert!(should_attempt_reconnect(true, false, None, now));
        // Must wait until next_retry_at
        let future = now + std::time::Duration::from_secs(4);
        assert!(!should_attempt_reconnect(true, false, Some(future), now));
        assert!(should_attempt_reconnect(true, false, Some(future), future));
        // Connected or no pairs -> do not reconnect
        assert!(!should_attempt_reconnect(true, true, None, now));
        assert!(!should_attempt_reconnect(false, false, None, now));
        assert_eq!(next_backoff_secs(2), 4);
        assert_eq!(next_backoff_secs(16), 30);
    }
}
