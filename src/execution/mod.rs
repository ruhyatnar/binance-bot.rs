pub mod futures;
pub mod spot;

use barter_execution::{
    AccountEvent, AccountEventKind, InstrumentAccountSnapshot, UnindexedAccountEvent,
    UnindexedAccountSnapshot,
    balance::AssetBalance,
    error::{ApiError, ConnectivityError, OrderError, UnindexedClientError, UnindexedOrderError},
    order::{
        Order, OrderKey, OrderKind, TimeInForce,
        id::{ClientOrderId, OrderId, StrategyId},
        request::{OrderRequestCancel, UnindexedOrderResponseCancel},
        state::{ActiveOrderState, Cancelled, InactiveOrderState, Open, OrderState},
    },
    trade::{AssetFees, Trade, TradeId},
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
    collections::{HashMap, HashSet, VecDeque},
    str::FromStr,
    sync::Mutex,
    time::Duration,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tracing::{debug, warn};

#[derive(Debug, Default)]
pub struct TerminalOrderTracker {
    inner: Mutex<(VecDeque<ClientOrderId>, HashSet<ClientOrderId>)>,
}

impl TerminalOrderTracker {
    const MAX_ENTRIES: usize = 512;

    pub fn record_terminal(&self, cid: ClientOrderId) {
        let mut guard = self.inner.lock().unwrap();
        if guard.1.insert(cid.clone()) {
            guard.0.push_back(cid);
            while guard.0.len() > Self::MAX_ENTRIES {
                if let Some(old) = guard.0.pop_front() {
                    guard.1.remove(&old);
                }
            }
        }
    }

    pub fn is_terminal(&self, cid: &ClientOrderId) -> bool {
        self.inner.lock().unwrap().1.contains(cid)
    }
}

#[derive(Debug)]
pub struct SeenTradeTracker {
    inner: Mutex<(DateTime<Utc>, VecDeque<TradeId>, HashSet<TradeId>)>,
}

impl SeenTradeTracker {
    const MAX_ENTRIES: usize = 2048;

    pub fn new(initial_time: DateTime<Utc>) -> Self {
        Self {
            inner: Mutex::new((initial_time, VecDeque::new(), HashSet::new())),
        }
    }

    pub fn last_time(&self) -> DateTime<Utc> {
        self.inner.lock().unwrap().0
    }

    pub fn record(&self, time: DateTime<Utc>, id: TradeId) -> bool {
        let mut guard = self.inner.lock().unwrap();
        if time > guard.0 {
            guard.0 = time;
        }
        if !guard.2.insert(id.clone()) {
            return false;
        }
        guard.1.push_back(id);
        while guard.1.len() > Self::MAX_ENTRIES {
            if let Some(old) = guard.1.pop_front() {
                guard.2.remove(&old);
            }
        }
        true
    }
}

pub fn tagged_client_order_id(strategy: &StrategyId) -> ClientOrderId {
    let prefix = match strategy.0.as_str() {
        "grid" => Some("grid_"),
        "smart_dca" => Some("dca_"),
        "trend_momentum" => Some("trd_"),
        "router" => Some("cls_"),
        _ => None,
    };
    let raw = ClientOrderId::random();
    match prefix {
        Some(p) => ClientOrderId::new(format!("{p}{}", raw.0)),
        None => raw,
    }
}

pub fn strategy_id_from_cid(cid: &str) -> StrategyId {
    if cid.starts_with("grid_") {
        StrategyId::new("grid")
    } else if cid.starts_with("dca_") {
        StrategyId::new("smart_dca")
    } else if cid.starts_with("trd_") {
        StrategyId::new("trend_momentum")
    } else if cid.starts_with("cls_") {
        StrategyId::new("router")
    } else {
        StrategyId::new("unknown")
    }
}

pub fn is_close_client_order_id(cid: &str) -> bool {
    cid.starts_with("cls_")
}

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
    let strategy = strategy_id_from_cid(&cid.0);
    let oid = OrderId::new(order_id.map(|id| id.to_string()).unwrap_or_default());

    Order::new(
        OrderKey::new(
            exchange,
            InstrumentNameExchange::new(symbol),
            strategy,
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

pub fn is_transport_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    [
        "timeout",
        "timed out",
        "connection closed",
        "socket closed",
        "stream closed",
        "channel closed",
        "disconnect",
        "connection",
        "socket",
        "broken pipe",
        "reset by peer",
        "not connected",
    ]
    .iter()
    .any(|kw| lower.contains(kw))
}

pub fn classify_order_error(msg: impl ToString) -> UnindexedOrderError {
    let text = msg.to_string();
    if is_transport_error(&text) {
        OrderError::Connectivity(ConnectivityError::Socket(text))
    } else {
        OrderError::Rejected(ApiError::OrderRejected(text))
    }
}

pub fn compute_quote_fees(
    commission: Decimal,
    commission_asset: Option<&str>,
    symbol: &str,
    price: Decimal,
) -> AssetFees<QuoteAsset> {
    if commission <= Decimal::ZERO {
        return AssetFees::quote_fees(Decimal::ZERO);
    }
    let Some(asset) = commission_asset.map(str::trim).filter(|s| !s.is_empty()) else {
        return AssetFees::quote_fees(commission);
    };
    if asset.eq_ignore_ascii_case("USDT") {
        return AssetFees::quote_fees(commission);
    }
    if let Some(base) = symbol.to_uppercase().strip_suffix("USDT") {
        if asset.eq_ignore_ascii_case(base) {
            return AssetFees::quote_fees(commission * price);
        }
    }
    debug!(symbol, commission_asset = asset, %commission, "non-USDT/non-base fee asset; recording 0 quote fee");
    AssetFees::quote_fees(Decimal::ZERO)
}

pub fn build_open_result(
    order_id: Option<i64>,
    executed_qty: Option<&str>,
    ts_ms: Option<i64>,
    key: &OrderKey<ExchangeId, InstrumentNameExchange>,
) -> Open {
    let oid = OrderId::new(
        order_id
            .map(|v| v.to_string())
            .unwrap_or_else(|| key.cid.0.to_string()),
    );
    let filled = parse_dec(executed_qty);
    let time = ts_ms
        .and_then(DateTime::from_timestamp_millis)
        .unwrap_or_else(Utc::now);
    Open::new(oid, time, filled)
}

pub fn classify_open_response(
    status: Option<&str>,
    order_id: Option<i64>,
    executed_qty: Option<&str>,
    orig_qty: Decimal,
    ts_ms: Option<i64>,
    key: &OrderKey<ExchangeId, InstrumentNameExchange>,
) -> Result<Open, UnindexedOrderError> {
    if matches!(
        status,
        Some("EXPIRED" | "EXPIRED_IN_MATCH" | "CANCELED" | "REJECTED")
    ) {
        return Err(classify_order_error(format!(
            "order immediately {}",
            status.unwrap_or("REJECTED")
        )));
    }
    let mut open = build_open_result(order_id, executed_qty, ts_ms, key);
    if status == Some("FILLED") && open.filled_quantity < orig_qty {
        open.filled_quantity = orig_qty;
    }
    Ok(open)
}

pub fn diff_disappeared_orders(
    prev: &HashMap<ClientOrderId, Order<ExchangeId, InstrumentNameExchange, Open>>,
    current: &[Order<ExchangeId, InstrumentNameExchange, Open>],
) -> Vec<
    Order<
        ExchangeId,
        InstrumentNameExchange,
        OrderState<AssetNameExchange, InstrumentNameExchange>,
    >,
> {
    let current_cids: HashSet<&ClientOrderId> = current.iter().map(|o| &o.key.cid).collect();
    prev.iter()
        .filter(|(cid, _)| !current_cids.contains(cid))
        .map(|(_, ord)| {
            Order::new(
                ord.key.clone(),
                ord.side,
                ord.price,
                ord.quantity,
                ord.kind,
                ord.time_in_force,
                OrderState::Inactive(InactiveOrderState::Expired),
            )
        })
        .collect()
}

pub fn filter_new_trades(
    mut trades: Vec<Trade<QuoteAsset, InstrumentNameExchange>>,
    cursors: &mut HashMap<InstrumentNameExchange, (DateTime<Utc>, HashSet<TradeId>)>,
    default_since: DateTime<Utc>,
) -> Vec<Trade<QuoteAsset, InstrumentNameExchange>> {
    trades.sort_by(|a, b| a.time_exchange.cmp(&b.time_exchange).then_with(|| a.id.0.cmp(&b.id.0)));
    let mut out = Vec::new();
    for trade in trades {
        let (since, seen) = cursors
            .entry(trade.instrument.clone())
            .or_insert_with(|| (default_since, HashSet::new()));
        if trade.time_exchange > *since {
            *since = trade.time_exchange;
            seen.clear();
        }
        if trade.time_exchange == *since && !seen.insert(trade.id.clone()) {
            continue;
        }
        if trade.time_exchange >= *since {
            out.push(trade);
        }
    }
    out
}

#[allow(clippy::too_many_arguments)]
pub fn parse_order_snapshot(
    exchange: ExchangeId,
    symbol: Option<String>,
    client_order_id: Option<String>,
    orig_client_order_id: Option<String>,
    order_id: Option<i64>,
    side: Option<&str>,
    order_type: Option<&str>,
    price: Option<&str>,
    orig_qty: Option<&str>,
    cum_filled_qty: Option<&str>,
    status: Option<&str>,
    reject_reason: Option<&str>,
    ts_ms: Option<i64>,
) -> Option<Order<ExchangeId, InstrumentNameExchange, OrderState<AssetNameExchange, InstrumentNameExchange>>>
{
    let symbol = symbol?;
    let cid_str = orig_client_order_id
        .filter(|s| !s.is_empty())
        .or_else(|| client_order_id.filter(|s| !s.is_empty()))?;
    let time = ts_ms
        .and_then(DateTime::from_timestamp_millis)
        .unwrap_or_else(Utc::now);
    let oid = OrderId::new(order_id.map(|v| v.to_string()).unwrap_or_default());
    let state = match status? {
        "FILLED" => OrderState::Inactive(InactiveOrderState::FullyFilled),
        "CANCELED" => OrderState::Inactive(InactiveOrderState::Cancelled(Cancelled::new(oid, time))),
        "EXPIRED" | "EXPIRED_IN_MATCH" => OrderState::Inactive(InactiveOrderState::Expired),
        "REJECTED" => OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
            ApiError::OrderRejected(reject_reason.unwrap_or("REJECTED").to_string()),
        ))),
        "NEW" | "PARTIALLY_FILLED" => OrderState::Active(ActiveOrderState::Open(Open::new(
            oid,
            time,
            parse_dec(cum_filled_qty),
        ))),
        _ => return None,
    };

    let side = match side {
        Some("SELL") => Side::Sell,
        _ => Side::Buy,
    };
    let kind = match order_type {
        Some("LIMIT") => OrderKind::Limit,
        _ => OrderKind::Market,
    };

    let strategy = strategy_id_from_cid(&cid_str);

    Some(Order::new(
        OrderKey::new(
            exchange,
            InstrumentNameExchange::new(symbol),
            strategy,
            ClientOrderId::new(cid_str),
        ),
        side,
        parse_dec(price),
        parse_dec(orig_qty),
        kind,
        TimeInForce::GoodUntilCancelled { post_only: false },
        state,
    ))
}

#[allow(clippy::too_many_arguments)]
pub fn parse_trade_row(
    trade_id: Option<i64>,
    order_id: Option<i64>,
    symbol: String,
    ts_ms: Option<i64>,
    is_buy: bool,
    price: Option<&str>,
    qty: Option<&str>,
    commission: Option<&str>,
    commission_asset: Option<&str>,
) -> Option<Trade<QuoteAsset, InstrumentNameExchange>> {
    let price = parse_dec(price);
    let quantity = parse_dec(qty);
    if price <= Decimal::ZERO || quantity <= Decimal::ZERO {
        return None;
    }
    let time_exchange = ts_ms
        .and_then(DateTime::from_timestamp_millis)
        .unwrap_or_else(Utc::now);
    let side = if is_buy { Side::Buy } else { Side::Sell };
    let fees = compute_quote_fees(parse_dec(commission), commission_asset, &symbol, price);
    Some(Trade {
        id: TradeId::new(trade_id.map(|v| v.to_string()).unwrap_or_default()),
        order_id: OrderId::new(order_id.map(|v| v.to_string()).unwrap_or_default()),
        instrument: InstrumentNameExchange::new(symbol),
        strategy: StrategyId::new("unknown"),
        time_exchange,
        side,
        price,
        quantity,
        fees,
    })
}

pub fn cancel_error(
    key: OrderKey<ExchangeId, InstrumentNameExchange>,
    msg: impl ToString,
) -> UnindexedOrderResponseCancel {
    UnindexedOrderResponseCancel::new(key, Err(classify_order_error(msg)))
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

pub fn compute_poll_since(
    cursors: &HashMap<InstrumentNameExchange, (DateTime<Utc>, HashSet<TradeId>)>,
    global_since: DateTime<Utc>,
) -> DateTime<Utc> {
    let base = cursors
        .values()
        .map(|(ts, _)| *ts)
        .min()
        .unwrap_or(global_since);
    base - chrono::Duration::seconds(5)
}

pub fn spawn_account_poller<S, SFut, T, TFut>(
    exchange: ExchangeId,
    symbols: Vec<InstrumentNameExchange>,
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
        let global_since = Utc::now();
        let mut trade_cursors: HashMap<InstrumentNameExchange, (DateTime<Utc>, HashSet<TradeId>)> =
            symbols
                .into_iter()
                .map(|sym| (sym, (global_since, HashSet::new())))
                .collect();
        let mut prev_open: HashMap<ClientOrderId, Order<ExchangeId, InstrumentNameExchange, Open>> =
            HashMap::new();

        loop {
            interval.tick().await;
            if tx.is_closed() {
                break;
            }
            match fetch_snapshot().await {
                Ok(snapshot) => {
                    let current_open: Vec<Order<ExchangeId, InstrumentNameExchange, Open>> = snapshot
                        .instruments
                        .iter()
                        .flat_map(|inst| inst.orders.iter())
                        .filter_map(|ord| match &ord.state {
                            OrderState::Active(ActiveOrderState::Open(open)) => Some(Order::new(
                                ord.key.clone(),
                                ord.side,
                                ord.price,
                                ord.quantity,
                                ord.kind,
                                ord.time_in_force,
                                open.clone(),
                            )),
                            _ => None,
                        })
                        .collect();
                    for disappeared in diff_disappeared_orders(&prev_open, &current_open) {
                        let ev = AccountEvent::new(
                            exchange,
                            AccountEventKind::OrderSnapshot(barter_integration::collection::snapshot::Snapshot(disappeared)),
                        );
                        if tx.send(ev).is_err() {
                            return;
                        }
                    }
                    prev_open = current_open
                        .into_iter()
                        .map(|o| (o.key.cid.clone(), o))
                        .collect();

                    let event = AccountEvent::new(exchange, AccountEventKind::Snapshot(snapshot));
                    if tx.send(event).is_err() {
                        break;
                    }
                }
                Err(err) => {
                    warn!(?exchange, ?err, "account_stream snapshot poll failed");
                }
            }

            let poll_since = compute_poll_since(&trade_cursors, global_since);
            match fetch_trades(poll_since).await {
                Ok(trades) => {
                    for trade in filter_new_trades(trades, &mut trade_cursors, global_since) {
                        let event = AccountEvent::new(exchange, AccountEventKind::Trade(trade));
                        if tx.send(event).is_err() {
                            return;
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

        let dbg = format!("{test_cfg:?}");
        assert!(!dbg.contains("secret-key-123"));
        assert!(!dbg.contains("secret-hmac-456"));
        assert!(!dbg.contains("pass-789"));
        assert!(dbg.contains("[REDACTED]"));
    }

    #[test]
    fn test_compute_quote_fees_handles_usdt_base_and_bnb() {
        use rust_decimal_macros::dec;
        let usdt = compute_quote_fees(dec!(0.5), Some("USDT"), "BTCUSDT", dec!(50000));
        assert_eq!(usdt.fees, dec!(0.5));

        let base = compute_quote_fees(dec!(0.001), Some("BTC"), "BTCUSDT", dec!(50000));
        assert_eq!(base.fees, dec!(50.0));

        let bnb = compute_quote_fees(dec!(0.01), Some("BNB"), "BTCUSDT", dec!(50000));
        assert_eq!(bnb.fees, dec!(0));
    }

    #[test]
    fn test_classify_order_error_and_parse_order_snapshot() {
        let conn = classify_order_error("WebSocket connection closed");
        assert!(matches!(conn, OrderError::Connectivity(_)));

        let rej = classify_order_error("Filter failure: MIN_NOTIONAL");
        assert!(matches!(rej, OrderError::Rejected(_)));

        let filled = parse_order_snapshot(
            ExchangeId::BinanceSpot,
            Some("BTCUSDT".into()),
            Some("cid-1".into()),
            None,
            Some(99),
            Some("BUY"),
            Some("LIMIT"),
            Some("50000"),
            Some("0.01"),
            Some("0.01"),
            Some("FILLED"),
            None,
            Some(1_700_000_000_000),
        )
        .expect("FILLED snapshot");
        assert!(matches!(filled.state, OrderState::Inactive(InactiveOrderState::FullyFilled)));
        assert_eq!(filled.key.cid, ClientOrderId::new("cid-1"));

        let canceled = parse_order_snapshot(
            ExchangeId::BinanceSpot,
            Some("BTCUSDT".into()),
            Some("cancel-cid".into()),
            Some("orig-cid".into()),
            Some(99),
            Some("BUY"),
            Some("LIMIT"),
            Some("50000"),
            Some("0.01"),
            Some("0"),
            Some("CANCELED"),
            None,
            Some(1_700_000_000_000),
        )
        .expect("CANCELED snapshot");
        assert!(matches!(canceled.state, OrderState::Inactive(InactiveOrderState::Cancelled(_))));
        assert_eq!(canceled.key.cid, ClientOrderId::new("orig-cid"));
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

    #[test]
    fn test_classify_open_response_handles_terminal_statuses_and_filled() {
        use rust_decimal_macros::dec;
        let key = OrderKey::new(
            ExchangeId::BinanceSpot,
            InstrumentNameExchange::new("BTCUSDT"),
            StrategyId::new("s"),
            ClientOrderId::new("cid-1"),
        );
        assert!(classify_open_response(Some("EXPIRED"), Some(1), Some("0"), dec!(1), None, &key).is_err());
        assert!(classify_open_response(Some("CANCELED"), Some(1), Some("0"), dec!(1), None, &key).is_err());
        assert!(classify_open_response(Some("REJECTED"), Some(1), Some("0"), dec!(1), None, &key).is_err());

        let filled = classify_open_response(Some("FILLED"), Some(2), Some("0"), dec!(0.5), None, &key)
            .expect("FILLED should normalize filled_quantity to orig_qty");
        assert_eq!(filled.filled_quantity, dec!(0.5));
    }

    #[test]
    fn test_terminal_order_tracker_prevents_ghost_reinsertion() {
        let tracker = TerminalOrderTracker::default();
        let cid = ClientOrderId::new("cid-race");
        assert!(!tracker.is_terminal(&cid));
        tracker.record_terminal(cid.clone());
        assert!(tracker.is_terminal(&cid));
    }

    #[test]
    fn test_diff_disappeared_orders_emits_inactive_snapshots() {
        use rust_decimal_macros::dec;
        let cid1 = ClientOrderId::new("o1");
        let cid2 = ClientOrderId::new("o2");
        let make_ord = |cid: &ClientOrderId| {
            Order::new(
                OrderKey::new(
                    ExchangeId::BinanceSpot,
                    InstrumentNameExchange::new("BTCUSDT"),
                    StrategyId::new("s"),
                    cid.clone(),
                ),
                Side::Buy,
                dec!(50000),
                dec!(0.1),
                OrderKind::Limit,
                TimeInForce::GoodUntilCancelled { post_only: false },
                Open::new(OrderId::new("1"), Utc::now(), dec!(0)),
            )
        };
        let mut prev = HashMap::new();
        prev.insert(cid1.clone(), make_ord(&cid1));
        prev.insert(cid2.clone(), make_ord(&cid2));
        let current = vec![make_ord(&cid2)];
        let disappeared = diff_disappeared_orders(&prev, &current);
        assert_eq!(disappeared.len(), 1);
        assert_eq!(disappeared[0].key.cid, cid1);
        assert!(matches!(disappeared[0].state, OrderState::Inactive(InactiveOrderState::Expired)));
    }

    #[test]
    fn test_filter_new_trades_preserves_unsorted_multi_symbol_trades() {
        use rust_decimal_macros::dec;
        let t0 = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let t1 = DateTime::from_timestamp(1_700_000_005, 0).unwrap();
        let t2 = DateTime::from_timestamp(1_700_000_002, 0).unwrap();
        let make_tr = |id: &str, sym: &str, ts: DateTime<Utc>| Trade {
            id: TradeId::new(id),
            order_id: OrderId::new("o"),
            instrument: InstrumentNameExchange::new(sym),
            strategy: StrategyId::new("s"),
            time_exchange: ts,
            side: Side::Buy,
            price: dec!(100),
            quantity: dec!(1),
            fees: AssetFees::quote_fees(dec!(0)),
        };
        let mut cursors = HashMap::new();
        // Symbol A at t1 (1005) appears BEFORE Symbol B at t2 (1002)
        let batch = vec![
            make_tr("a1", "BTCUSDT", t1),
            make_tr("b1", "ETHUSDT", t2),
        ];
        let out = filter_new_trades(batch, &mut cursors, t0);
        assert_eq!(out.len(), 2);
        // Repeating the same batch must deduplicate both
        let dup = vec![
            make_tr("a1", "BTCUSDT", t1),
            make_tr("b1", "ETHUSDT", t2),
        ];
        assert!(filter_new_trades(dup, &mut cursors, t0).is_empty());
    }

    #[test]
    fn test_strategy_id_roundtrips_through_client_order_id_and_parse_open_order() {
        for name in ["grid", "smart_dca", "trend_momentum", "router"] {
            let sid = StrategyId::new(name);
            let cid = tagged_client_order_id(&sid);
            assert!(cid.0.len() <= 36);
            assert_eq!(strategy_id_from_cid(&cid.0), sid);

            let parsed = parse_open_order(
                ExchangeId::BinanceSpot,
                "BTCUSDT".into(),
                Some("BUY"),
                Some("LIMIT"),
                Some("50000"),
                Some("0.01"),
                Some("0"),
                Some(1_700_000_000_000),
                Some(cid.0.to_string()),
                Some(42),
            );
            assert_eq!(parsed.key.strategy, sid);
        }
        assert!(is_close_client_order_id(&tagged_client_order_id(&StrategyId::new("router")).0));
        assert!(!is_close_client_order_id(&tagged_client_order_id(&StrategyId::new("grid")).0));
    }

    #[test]
    fn test_is_transport_error_does_not_match_market_is_closed() {
        assert!(!is_transport_error("Market is closed"));
        assert!(is_transport_error("WebSocket connection closed"));
        assert!(is_transport_error("stream closed unexpectedly"));
    }

    #[test]
    fn test_seen_trade_tracker_bounds_size_and_tracks_last_time() {
        let t0 = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let t1 = DateTime::from_timestamp(1_700_000_010, 0).unwrap();
        let tracker = SeenTradeTracker::new(t0);
        assert_eq!(tracker.last_time(), t0);
        assert!(tracker.record(t1, TradeId::new("1")));
        assert!(!tracker.record(t1, TradeId::new("1")));
        assert_eq!(tracker.last_time(), t1);
        for i in 2..=2100 {
            assert!(tracker.record(t1, TradeId::new(i.to_string())));
        }
        assert_eq!(tracker.inner.lock().unwrap().2.len(), SeenTradeTracker::MAX_ENTRIES);
    }

    #[test]
    fn test_compute_poll_since_retains_untraded_symbol_cursor() {
        let t0 = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let t1 = DateTime::from_timestamp(1_700_000_100, 0).unwrap();
        let mut cursors = HashMap::new();
        cursors.insert(InstrumentNameExchange::new("BTCUSDT"), (t1, HashSet::new()));
        cursors.insert(InstrumentNameExchange::new("ETHUSDT"), (t0, HashSet::new()));
        assert_eq!(compute_poll_since(&cursors, t0), t0 - chrono::Duration::seconds(5));
    }
}
