pub mod futures;
pub mod spot;

use barter_execution::{
    AccountEvent, AccountEventKind, InstrumentAccountSnapshot, UnindexedAccountEvent,
    UnindexedAccountSnapshot,
    balance::AssetBalance,
    error::{ConnectivityError, OrderError, UnindexedClientError, UnindexedOrderError},
    order::{
        Order, OrderKey, OrderKind, TimeInForce,
        id::{ClientOrderId, OrderId, StrategyId},
        request::{OrderRequestCancel, UnindexedOrderResponseCancel},
        state::{ActiveOrderState, Cancelled, Open, OrderState},
    },
    trade::{Trade, TradeId},
};
use barter_instrument::{
    Side,
    asset::{QuoteAsset, name::AssetNameExchange},
    exchange::ExchangeId,
    instrument::name::InstrumentNameExchange,
};
use binance_sdk::config::{ConfigurationRestApi, ConfigurationWebsocketApi, PrivateKey};
use chrono::{DateTime, Utc};
use ::futures::stream::BoxStream;
use rust_decimal::Decimal;
use std::{
    collections::{HashMap, HashSet},
    str::FromStr,
    time::Duration,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tracing::warn;

#[derive(Clone)]
pub struct BinanceExecutionConfig {
    pub api_key: String,
    pub api_secret: Option<String>,
    pub private_key_path: Option<String>,
    pub private_key_passphrase: Option<String>,
    pub testnet: bool,
    pub futures_leverage: u32,
    pub futures_isolated: bool,
    pub symbols: Vec<String>,
}

impl std::fmt::Debug for BinanceExecutionConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BinanceExecutionConfig")
            .field("api_key", &"[REDACTED]")
            .field("api_secret", &self.api_secret.as_ref().map(|_| "[REDACTED]"))
            .field("private_key_path", &self.private_key_path)
            .field(
                "private_key_passphrase",
                &self.private_key_passphrase.as_ref().map(|_| "[REDACTED]"),
            )
            .field("testnet", &self.testnet)
            .field("futures_leverage", &self.futures_leverage)
            .field("futures_isolated", &self.futures_isolated)
            .field("symbols", &self.symbols)
            .finish()
    }
}

impl BinanceExecutionConfig {
    pub fn endpoint_label(&self) -> &'static str {
        if self.testnet {
            "testnet"
        } else {
            "production"
        }
    }
}

pub fn build_rest_config(cfg: &BinanceExecutionConfig) -> ConfigurationRestApi {
    let mut builder = ConfigurationRestApi::builder().api_key(cfg.api_key.clone());
    if let Some(ref path) = cfg.private_key_path {
        builder = builder.private_key(PrivateKey::File(path.clone()));
        if let Some(ref pass) = cfg.private_key_passphrase {
            builder = builder.private_key_passphrase(pass.clone());
        }
    } else if let Some(ref secret) = cfg.api_secret {
        builder = builder.api_secret(secret.clone());
    }
    builder.build().expect("valid binance rest config")
}

pub fn build_ws_api_config(cfg: &BinanceExecutionConfig) -> ConfigurationWebsocketApi {
    let mut builder = ConfigurationWebsocketApi::builder().api_key(cfg.api_key.clone());
    if let Some(ref path) = cfg.private_key_path {
        builder = builder.private_key(PrivateKey::File(path.clone()));
        if let Some(ref pass) = cfg.private_key_passphrase {
            builder = builder.private_key_passphrase(pass.clone());
        }
    } else if let Some(ref secret) = cfg.api_secret {
        builder = builder.api_secret(secret.clone());
    }
    builder.build().expect("valid binance ws api config")
}

pub fn parse_dec(s: Option<&str>) -> Decimal {
    s.and_then(|v| Decimal::from_str(v).ok())
        .unwrap_or(Decimal::ZERO)
}

pub fn resolve_cancel_id(
    request: &OrderRequestCancel<ExchangeId, &InstrumentNameExchange>,
) -> Result<i64, String> {
    if let Some(id) = &request.state.id {
        if let Ok(parsed) = id.0.parse::<i64>() {
            return Ok(parsed);
        }
    }
    Err(request.key.cid.0.to_string())
}

pub fn build_account_snapshot(
    exchange: ExchangeId,
    balances: Vec<AssetBalance<AssetNameExchange>>,
    instruments: &[InstrumentNameExchange],
    open_orders: Vec<Order<ExchangeId, InstrumentNameExchange, Open>>,
) -> UnindexedAccountSnapshot {
    let mut by_inst: HashMap<InstrumentNameExchange, Vec<_>> = HashMap::new();
    for inst in instruments {
        by_inst.entry(inst.clone()).or_default();
    }
    for order in open_orders {
        let inst = order.key.instrument.clone();
        by_inst.entry(inst).or_default().push(Order {
            key: order.key,
            side: order.side,
            price: order.price,
            quantity: order.quantity,
            kind: order.kind,
            time_in_force: order.time_in_force,
            state: OrderState::Active(ActiveOrderState::Open(order.state)),
        });
    }

    let snapshots = by_inst
        .into_iter()
        .map(|(instrument, orders)| InstrumentAccountSnapshot::new(instrument, orders))
        .collect();

    UnindexedAccountSnapshot::new(exchange, balances, snapshots)
}

#[allow(clippy::too_many_arguments)]
pub fn parse_open_order(
    exchange: ExchangeId,
    symbol: String,
    side: Option<&str>,
    order_type: Option<&str>,
    price: Option<&str>,
    orig_qty: Option<&str>,
    executed_qty: Option<&str>,
    time: Option<i64>,
    client_order_id: Option<String>,
    order_id: Option<i64>,
) -> Order<ExchangeId, InstrumentNameExchange, Open> {
    let side = match side {
        Some("SELL") => Side::Sell,
        _ => Side::Buy,
    };
    let kind = match order_type {
        Some("LIMIT") => OrderKind::Limit,
        _ => OrderKind::Market,
    };
    let time = time
        .and_then(DateTime::from_timestamp_millis)
        .unwrap_or_else(Utc::now);
    let cid = client_order_id
        .map(ClientOrderId::new)
        .unwrap_or_else(ClientOrderId::random);
    let oid = OrderId::new(order_id.map(|id| id.to_string()).unwrap_or_default());

    Order::new(
        OrderKey::new(
            exchange,
            InstrumentNameExchange::new(symbol),
            StrategyId::new("unknown"),
            cid,
        ),
        side,
        parse_dec(price),
        parse_dec(orig_qty),
        kind,
        TimeInForce::GoodUntilCancelled { post_only: false },
        Open::new(oid, time, parse_dec(executed_qty)),
    )
}

pub fn clone_order_key(
    key: &OrderKey<ExchangeId, &InstrumentNameExchange>,
) -> OrderKey<ExchangeId, InstrumentNameExchange> {
    OrderKey::new(
        key.exchange,
        key.instrument.clone(),
        key.strategy.clone(),
        key.cid.clone(),
    )
}

pub fn socket_order_err(msg: impl ToString) -> UnindexedOrderError {
    OrderError::Connectivity(ConnectivityError::Socket(msg.to_string()))
}

pub fn cancel_error(
    key: OrderKey<ExchangeId, InstrumentNameExchange>,
    msg: impl ToString,
) -> UnindexedOrderResponseCancel {
    UnindexedOrderResponseCancel::new(key, Err(socket_order_err(msg)))
}

pub fn cancel_ok(
    key: OrderKey<ExchangeId, InstrumentNameExchange>,
    order_id: Option<i64>,
) -> UnindexedOrderResponseCancel {
    let oid = OrderId::new(
        order_id
            .map(|v| v.to_string())
            .unwrap_or_else(|| key.cid.0.to_string()),
    );
    UnindexedOrderResponseCancel::new(key, Ok(Cancelled::new(oid, Utc::now())))
}

pub fn spawn_account_poller<S, SFut, T, TFut>(
    exchange: ExchangeId,
    fetch_snapshot: S,
    fetch_trades: T,
) -> BoxStream<'static, UnindexedAccountEvent>
where
    S: Fn() -> SFut + Send + 'static,
    SFut: std::future::Future<Output = Result<UnindexedAccountSnapshot, UnindexedClientError>> + Send,
    T: Fn(DateTime<Utc>) -> TFut + Send + 'static,
    TFut: std::future::Future<
            Output = Result<Vec<Trade<QuoteAsset, InstrumentNameExchange>>, UnindexedClientError>,
        > + Send,
{
    let (tx, rx) = mpsc::unbounded_channel();

    tokio::spawn(async move {
        // shortcut: REST polling every 5s instead of User Data Stream WebSocket; upgrade to WS listenKey if sub-second fill latency is needed.
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        let mut since = Utc::now();
        let mut seen_trades: HashSet<TradeId> = HashSet::new();

        loop {
            interval.tick().await;
            if tx.is_closed() {
                break;
            }
            match fetch_snapshot().await {
                Ok(snapshot) => {
                    let event = AccountEvent::new(exchange, AccountEventKind::Snapshot(snapshot));
                    if tx.send(event).is_err() {
                        break;
                    }
                }
                Err(err) => {
                    warn!(?exchange, ?err, "account_stream snapshot poll failed");
                }
            }

            match fetch_trades(since).await {
                Ok(trades) => {
                    for trade in trades {
                        if seen_trades.insert(trade.id.clone()) {
                            if trade.time_exchange > since {
                                since = trade.time_exchange;
                            }
                            let event =
                                AccountEvent::new(exchange, AccountEventKind::Trade(trade));
                            if tx.send(event).is_err() {
                                return;
                            }
                        }
                    }
                }
                Err(err) => {
                    warn!(?exchange, ?err, "account_stream trade poll failed");
                }
            }
        }
    });

    Box::pin(UnboundedReceiverStream::new(rx))
}

#[cfg(test)]
mod tests {
    use super::*;
    use barter_execution::order::request::RequestCancel;

    #[test]
    fn test_testnet_flag_and_debug_redaction() {
        let test_cfg = BinanceExecutionConfig {
            api_key: "secret-key-123".into(),
            api_secret: Some("secret-hmac-456".into()),
            private_key_path: None,
            private_key_passphrase: Some("pass-789".into()),
            testnet: true,
            futures_leverage: 3,
            futures_isolated: true,
            symbols: vec!["BTCUSDT".into()],
        };
        let prod_cfg = BinanceExecutionConfig {
            testnet: false,
            ..test_cfg.clone()
        };
        assert_eq!(test_cfg.endpoint_label(), "testnet");
        assert_eq!(prod_cfg.endpoint_label(), "production");

        let dbg = format!("{test_cfg:?}");
        assert!(!dbg.contains("secret-key-123"));
        assert!(!dbg.contains("secret-hmac-456"));
        assert!(!dbg.contains("pass-789"));
        assert!(dbg.contains("[REDACTED]"));
    }

    #[test]
    fn test_resolve_cancel_id_handles_numeric_non_numeric_and_none() {
        let inst = InstrumentNameExchange::new("BTCUSDT");
        let cid = ClientOrderId::new("cid-abc");

        let numeric = OrderRequestCancel::new(
            OrderKey::new(ExchangeId::BinanceSpot, &inst, StrategyId::new("s"), cid.clone()),
            RequestCancel::new(Some(OrderId::new("123456"))),
        );
        assert_eq!(resolve_cancel_id(&numeric), Ok(123456));

        let non_numeric = OrderRequestCancel::new(
            OrderKey::new(ExchangeId::BinanceSpot, &inst, StrategyId::new("s"), cid.clone()),
            RequestCancel::new(Some(OrderId::new("not-a-number"))),
        );
        assert_eq!(resolve_cancel_id(&non_numeric), Err("cid-abc".to_string()));

        let missing = OrderRequestCancel::new(
            OrderKey::new(ExchangeId::BinanceSpot, &inst, StrategyId::new("s"), cid),
            RequestCancel::new(None),
        );
        assert_eq!(resolve_cancel_id(&missing), Err("cid-abc".to_string()));
    }

    #[test]
    fn test_build_ws_api_config_hmac_and_ed25519_redacted() {
        let hmac_cfg = BinanceExecutionConfig {
            api_key: "ws-key-123".into(),
            api_secret: Some("ws-secret-456".into()),
            private_key_path: None,
            private_key_passphrase: None,
            testnet: true,
            futures_leverage: 3,
            futures_isolated: true,
            symbols: vec!["BTCUSDT".into()],
        };
        let ws_hmac = build_ws_api_config(&hmac_cfg);
        let dbg_hmac = format!("{ws_hmac:?}");
        assert!(!dbg_hmac.contains("ws-key-123"));
        assert!(!dbg_hmac.contains("ws-secret-456"));
        assert!(dbg_hmac.contains("[REDACTED]"));

        let ed_cfg = BinanceExecutionConfig {
            api_key: "ws-key-123".into(),
            api_secret: None,
            private_key_path: Some("./keys/test.pem".into()),
            private_key_passphrase: Some("pass-999".into()),
            testnet: true,
            futures_leverage: 3,
            futures_isolated: true,
            symbols: vec!["BTCUSDT".into()],
        };
        let ws_ed = build_ws_api_config(&ed_cfg);
        let dbg_ed = format!("{ws_ed:?}");
        assert!(!dbg_ed.contains("ws-key-123"));
        assert!(!dbg_ed.contains("pass-999"));
        assert!(dbg_ed.contains("[REDACTED]"));
    }
}
