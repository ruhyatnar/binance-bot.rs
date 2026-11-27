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
use tracing::{debug, info};

fn parse_level(price: Option<&str>, amount: Option<&str>) -> Option<Level> {
    let p = Decimal::from_str(price?).ok()?;
    let a = Decimal::from_str(amount?).ok()?;
    if p <= Decimal::ZERO || a < Decimal::ZERO {
        return None;
    }
    Some(Level::new(p, a))
}

pub fn spot_agg_trade_to_event(
    idx: InstrumentIndex,
    msg: &AggTradeResponse,
) -> Option<MarketStreamEvent<InstrumentIndex, DataKind>> {
    let price: f64 = msg.p.as_deref()?.parse().ok()?;
    let amount: f64 = msg.q.as_deref()?.parse().ok()?;
    if price <= 0.0 || amount < 0.0 {
        return None;
    }
    let time_exchange = msg
        .t_uppercase
        .or(msg.e_uppercase)
        .and_then(DateTime::from_timestamp_millis)
        .unwrap_or_else(Utc::now);
    let side = if msg.m == Some(true) {
        Side::Sell
    } else {
        Side::Buy
    };
    Some(ReconnectEvent::Item(MarketEvent {
        time_exchange,
        time_received: Utc::now(),
        exchange: ExchangeId::BinanceSpot,
        instrument: idx,
        kind: DataKind::Trade(PublicTrade {
            id: msg.a.map(|v| v.to_string()).unwrap_or_default(),
            price,
            amount,
            side,
        }),
    }))
}

pub fn spot_book_ticker_to_event(
    idx: InstrumentIndex,
    msg: &BookTickerResponse,
) -> Option<MarketStreamEvent<InstrumentIndex, DataKind>> {
    let best_bid = parse_level(msg.b.as_deref(), msg.b_uppercase.as_deref());
    let best_ask = parse_level(msg.a.as_deref(), msg.a_uppercase.as_deref());
    if best_bid.is_none() && best_ask.is_none() {
        return None;
    }
    let now = Utc::now();
    Some(ReconnectEvent::Item(MarketEvent {
        time_exchange: now,
        time_received: now,
        exchange: ExchangeId::BinanceSpot,
        instrument: idx,
        kind: DataKind::OrderBookL1(OrderBookL1 {
            last_update_time: now,
            best_bid,
            best_ask,
        }),
    }))
}

pub fn futures_agg_trade_to_event(
    idx: InstrumentIndex,
    msg: &AggregateTradeStreamsResponse,
) -> Option<MarketStreamEvent<InstrumentIndex, DataKind>> {
    let price: f64 = msg.p.as_deref()?.parse().ok()?;
    let amount: f64 = msg.q.as_deref()?.parse().ok()?;
    if price <= 0.0 || amount < 0.0 {
        return None;
    }
    let time_exchange = msg
        .t_uppercase
        .or(msg.e_uppercase)
        .and_then(DateTime::from_timestamp_millis)
        .unwrap_or_else(Utc::now);
    let side = if msg.m == Some(true) {
        Side::Sell
    } else {
        Side::Buy
    };
    Some(ReconnectEvent::Item(MarketEvent {
        time_exchange,
        time_received: Utc::now(),
        exchange: ExchangeId::BinanceFuturesUsd,
        instrument: idx,
        kind: DataKind::Trade(PublicTrade {
            id: msg.a.map(|v| v.to_string()).unwrap_or_default(),
            price,
            amount,
            side,
        }),
    }))
}

pub fn futures_book_ticker_to_event(
    idx: InstrumentIndex,
    msg: &IndividualSymbolBookTickerStreamsResponse,
) -> Option<MarketStreamEvent<InstrumentIndex, DataKind>> {
    let best_bid = parse_level(msg.b.as_deref(), msg.b_uppercase.as_deref());
    let best_ask = parse_level(msg.a.as_deref(), msg.a_uppercase.as_deref());
    if best_bid.is_none() && best_ask.is_none() {
        return None;
    }
    let time_exchange = msg
        .t_uppercase
        .or(msg.e_uppercase)
        .and_then(DateTime::from_timestamp_millis)
        .unwrap_or_else(Utc::now);
    Some(ReconnectEvent::Item(MarketEvent {
        time_exchange,
        time_received: Utc::now(),
        exchange: ExchangeId::BinanceFuturesUsd,
        instrument: idx,
        kind: DataKind::OrderBookL1(OrderBookL1 {
            last_update_time: time_exchange,
            best_bid,
            best_ask,
        }),
    }))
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
    let mut keep_streams: Vec<Box<dyn Any + Send>> = Vec::new();
    let mut spot_client_opt: Option<SpotWsStreamsClient> = None;
    let mut futures_client_opt: Option<FuturesWsStreams> = None;

    let mut sub_id: u32 = 1;
    let mut next_sub_id = || {
        let id = sub_id;
        sub_id += 1;
        id.to_string()
    };

    if !spot_pairs.is_empty() {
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
            .connect_with_config(WebsocketStreamsConnectConfig {
                streams,
                mode: None,
            })
            .await?;
        for (i, (idx, sym)) in spot_pairs.iter().enumerate() {
            if i > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(260)).await;
            }
            let lower = sym.to_lowercase();
            let trade_stream = client
                .agg_trade(
                    AggTradeParams::builder(lower.clone())
                        .id(next_sub_id())
                        .build()?,
                )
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
            let book_stream = client
                .book_ticker(
                    BookTickerParams::builder(lower)
                        .id(next_sub_id())
                        .build()?,
                )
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
        spot_client_opt = Some(client);
    }

    if !futures_pairs.is_empty() {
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
            .connect_with_config(WebsocketStreamsConnectConfig {
                streams,
                mode: None,
            })
            .await?;
        for (i, (idx, sym)) in futures_pairs.iter().enumerate() {
            if i > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(260)).await;
            }
            let lower = sym.to_lowercase();
            let trade_stream = client
                .aggregate_trade_streams(
                    AggregateTradeStreamsParams::builder(lower.clone())
                        .id(next_sub_id())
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
            let book_stream = client
                .individual_symbol_book_ticker_streams(
                    IndividualSymbolBookTickerStreamsParams::builder(lower)
                        .id(next_sub_id())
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
        futures_client_opt = Some(client);
    }

    info!(
        spot_pairs = ?spot_pairs.iter().map(|(_, s)| s.as_str()).collect::<Vec<_>>(),
        futures_pairs = ?futures_pairs.iter().map(|(_, s)| s.as_str()).collect::<Vec<_>>(),
        testnet,
        "subscribed Binance WS streams for signal/watchlist pairs"
    );

    tokio::spawn(async move {
        let _keep_streams = keep_streams;
        tx.closed().await;
        if let Some(c) = spot_client_opt {
            let _ = c.disconnect().await;
        }
        if let Some(c) = futures_client_opt {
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
}
