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

type SeenTradeKey = (InstrumentNameExchange, TradeId);
type SeenTradeState = (DateTime<Utc>, VecDeque<SeenTradeKey>, HashSet<SeenTradeKey>);
type TrackedOpenOrder = (DateTime<Utc>, Order<ExchangeId, InstrumentNameExchange, Open>);

#[derive(Debug)]
pub struct SeenTradeTracker {
    inner: Mutex<SeenTradeState>,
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

    pub fn record(
        &self,
        instrument: &InstrumentNameExchange,
        time: DateTime<Utc>,
        id: TradeId,
    ) -> bool {
        let mut guard = self.inner.lock().unwrap();
        if time > guard.0 {
            guard.0 = time;
        }
        let key = (instrument.clone(), id);
        if !guard.2.insert(key.clone()) {
            return false;
        }
        guard.1.push_back(key);
        while guard.1.len() > Self::MAX_ENTRIES {
            if let Some(old) = guard.1.pop_front() {
                guard.2.remove(&old);
            }
        }
        true
    }
}

#[derive(Debug, Default)]
pub struct OpenOrderTracker {
    inner: Mutex<HashMap<ClientOrderId, TrackedOpenOrder>>,
}

impl OpenOrderTracker {
    pub fn seed(&self, orders: &[Order<ExchangeId, InstrumentNameExchange, Open>]) {
        let now = Utc::now();
        let mut guard = self.inner.lock().unwrap();
        for ord in orders {
            guard
                .entry(ord.key.cid.clone())
                .or_insert_with(|| (now, ord.clone()));
        }
    }

    pub fn record_open(&self, order: Order<ExchangeId, InstrumentNameExchange, Open>) {
        let mut guard = self.inner.lock().unwrap();
        guard.insert(order.key.cid.clone(), (Utc::now(), order));
    }

    pub fn apply_order_snapshot(
        &self,
        order: &Order<
            ExchangeId,
            InstrumentNameExchange,
            OrderState<AssetNameExchange, InstrumentNameExchange>,
        >,
    ) {
        let mut guard = self.inner.lock().unwrap();
        match &order.state {
            OrderState::Active(ActiveOrderState::Open(open)) => {
                guard.insert(
                    order.key.cid.clone(),
                    (
                        Utc::now(),
                        Order::new(
                            order.key.clone(),
                            order.side,
                            order.price,
                            order.quantity,
                            order.kind,
                            order.time_in_force,
                            open.clone(),
                        ),
                    ),
                );
            }
            OrderState::Inactive(_) => {
                guard.remove(&order.key.cid);
            }
            OrderState::Active(_) => {}
        }
    }

    pub fn reconcile(
        &self,
        current: &[Order<ExchangeId, InstrumentNameExchange, Open>],
        fetch_started_at: DateTime<Utc>,
    ) -> Vec<
        Order<
            ExchangeId,
            InstrumentNameExchange,
            OrderState<AssetNameExchange, InstrumentNameExchange>,
        >,
    > {
        let mut guard = self.inner.lock().unwrap();
        let current_cids: HashSet<&ClientOrderId> = current.iter().map(|o| &o.key.cid).collect();
        let mut disappeared = Vec::new();
        let mut next = HashMap::new();

        for (cid, (observed_at, ord)) in guard.drain() {
            if current_cids.contains(&cid) {
                next.insert(cid, (observed_at, ord));
            } else if observed_at >= fetch_started_at {
                // Observed after fetch_open_orders began; preserve so stale snapshots don't expire live orders.
                next.insert(cid, (observed_at, ord));
            } else {
                disappeared.push(Order::new(
                    ord.key,
                    ord.side,
                    ord.price,
                    ord.quantity,
                    ord.kind,
                    ord.time_in_force,
                    OrderState::Inactive(InactiveOrderState::Expired),
                ));
            }
        }
        for ord in current {
            next.entry(ord.key.cid.clone())
                .or_insert_with(|| (fetch_started_at, ord.clone()));
        }
        *guard = next;
        disappeared
    }
}

pub fn tagged_client_order_id_for_order(
    strategy: &StrategyId,
    reduce_only: bool,
) -> ClientOrderId {
    let prefix = match (strategy.0.as_str(), reduce_only) {
        ("grid", false) => Some("grid_"),
        ("grid", true) => Some("grid_ro_"),
        ("smart_dca", false) => Some("dca_"),
        ("smart_dca", true) => Some("dca_ro_"),
        ("trend_momentum", false) => Some("trd_"),
        ("trend_momentum", true) => Some("trd_ro_"),
        ("router", _) => Some("cls_"),
        (_, true) => Some("ro_"),
        (_, false) => None,
    };
    let raw = ClientOrderId::random();
    match prefix {
        Some(p) => ClientOrderId::new(format!("{p}{}", raw.0)),
        None => raw,
    }
}

pub fn tagged_client_order_id(strategy: &StrategyId) -> ClientOrderId {
    tagged_client_order_id_for_order(strategy, false)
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
        || cid.starts_with("ro_")
        || cid.starts_with("grid_ro_")
        || cid.starts_with("dca_ro_")
        || cid.starts_with("trd_ro_")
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
    if let Some(id) = &request.state.id
        && let Ok(parsed) = id.0.parse::<i64>()
    {
        return Ok(parsed);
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
    if let Some(base) = symbol.to_uppercase().strip_suffix("USDT")
        && asset.eq_ignore_ascii_case(base)
    {
        return AssetFees::quote_fees(commission * price);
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
    client_order_id: Option<&str>,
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
    let strategy = client_order_id
        .filter(|s| !s.is_empty())
        .map(strategy_id_from_cid)
        .unwrap_or_else(|| StrategyId::new("unknown"));
    Some(Trade {
        id: TradeId::new(trade_id.map(|v| v.to_string()).unwrap_or_default()),
        order_id: OrderId::new(order_id.map(|v| v.to_string()).unwrap_or_default()),
        instrument: InstrumentNameExchange::new(symbol),
        strategy,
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

pub const TRADE_PAGE_LIMIT: usize = 500;
pub const MAX_TRADE_PAGES: usize = 20;

pub fn build_symbol_poll_since(
    cursors: &HashMap<InstrumentNameExchange, (DateTime<Utc>, HashSet<TradeId>)>,
) -> HashMap<InstrumentNameExchange, DateTime<Utc>> {
    let overlap = chrono::Duration::seconds(5);
    cursors
        .iter()
        .map(|(sym, (ts, _))| (sym.clone(), *ts - overlap))
        .collect()
}

pub fn advance_idle_trade_cursors(
    cursors: &mut HashMap<InstrumentNameExchange, (DateTime<Utc>, HashSet<TradeId>)>,
    poll_started_at: DateTime<Utc>,
) {
    let floor = poll_started_at - chrono::Duration::seconds(5);
    for (ts, seen) in cursors.values_mut() {
        if *ts < floor {
            *ts = floor;
            seen.clear();
        }
    }
}

pub fn next_trade_page_from_id(page_len: usize, limit: usize, max_id: Option<i64>) -> Option<i64> {
    if page_len >= limit {
        max_id.map(|id| id + 1)
    } else {
        None
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn resync_account_state<FBFut, FOFut>(
    exchange: ExchangeId,
    instruments: &[InstrumentNameExchange],
    open_tracker: &OpenOrderTracker,
    terminal_cids: &TerminalOrderTracker,
    tx: &mpsc::UnboundedSender<UnindexedAccountEvent>,
    fetch_balances: FBFut,
    fetch_open_orders: FOFut,
    label: &str,
) -> bool
where
    FBFut: std::future::Future<
        Output = Result<Vec<AssetBalance<AssetNameExchange>>, UnindexedClientError>,
    >,
    FOFut: std::future::Future<
        Output = Result<Vec<Order<ExchangeId, InstrumentNameExchange, Open>>, UnindexedClientError>,
    >,
{
    use barter_integration::collection::snapshot::Snapshot;

    let fetch_started_at = Utc::now();
    let bal_res = fetch_balances.await;
    let ord_res = fetch_open_orders.await;

    match (bal_res, ord_res) {
        (Ok(balances), Ok(raw_open)) => {
            let open_orders: Vec<_> = raw_open
                .into_iter()
                .filter(|o| !terminal_cids.is_terminal(&o.key.cid))
                .collect();
            for disappeared in open_tracker.reconcile(&open_orders, fetch_started_at) {
                if tx
                    .send(AccountEvent::new(
                        exchange,
                        AccountEventKind::OrderSnapshot(Snapshot(disappeared)),
                    ))
                    .is_err()
                {
                    return false;
                }
            }
            let snapshot = build_account_snapshot(exchange, balances, instruments, open_orders);
            tx.send(AccountEvent::new(
                exchange,
                AccountEventKind::Snapshot(snapshot),
            ))
            .is_ok()
        }
        (Ok(balances), Err(err)) => {
            warn!(?err, "{label} resync fetch_open_orders failed; preserving tracked open orders");
            for bal in balances {
                if tx
                    .send(AccountEvent::new(
                        exchange,
                        AccountEventKind::BalanceSnapshot(Snapshot(bal)),
                    ))
                    .is_err()
                {
                    return false;
                }
            }
            true
        }
        (Err(err), Ok(raw_open)) => {
            warn!(?err, "{label} resync fetch_balances failed; reconciling open orders");
            let open_orders: Vec<_> = raw_open
                .into_iter()
                .filter(|o| !terminal_cids.is_terminal(&o.key.cid))
                .collect();
            for disappeared in open_tracker.reconcile(&open_orders, fetch_started_at) {
                if tx
                    .send(AccountEvent::new(
                        exchange,
                        AccountEventKind::OrderSnapshot(Snapshot(disappeared)),
                    ))
                    .is_err()
                {
                    return false;
                }
            }
            for ord in open_orders {
                let wrapped = Order::new(
                    ord.key,
                    ord.side,
                    ord.price,
                    ord.quantity,
                    ord.kind,
                    ord.time_in_force,
                    OrderState::Active(ActiveOrderState::Open(ord.state)),
                );
                if tx
                    .send(AccountEvent::new(
                        exchange,
                        AccountEventKind::OrderSnapshot(Snapshot(wrapped)),
                    ))
                    .is_err()
                {
                    return false;
                }
            }
            true
        }
        (Err(b_err), Err(o_err)) => {
            warn!(?b_err, ?o_err, "{label} resync balances and open orders failed");
            true
        }
    }
}

pub async fn backfill_outage_trades<FT, FTFut>(
    exchange: ExchangeId,
    pending_outage_since: &mut Option<DateTime<Utc>>,
    uds_seen: &SeenTradeTracker,
    tx: &mpsc::UnboundedSender<UnindexedAccountEvent>,
    fetch_trades: FT,
    label: &str,
) -> bool
where
    FT: FnOnce(DateTime<Utc>) -> FTFut,
    FTFut: std::future::Future<
        Output = Result<Vec<Trade<QuoteAsset, InstrumentNameExchange>>, UnindexedClientError>,
    >,
{
    let Some(since) = *pending_outage_since else {
        return true;
    };
    match fetch_trades(since).await {
        Ok(trades) => {
            *pending_outage_since = None;
            for tr in trades {
                if uds_seen.record(&tr.instrument, tr.time_exchange, tr.id.clone())
                    && tx
                        .send(AccountEvent::new(exchange, AccountEventKind::Trade(tr)))
                        .is_err()
                {
                    return false;
                }
            }
            true
        }
        Err(err) => {
            warn!(?err, ?since, "{label} outage trade backfill failed; will retry");
            true
        }
    }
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
    T: Fn(HashMap<InstrumentNameExchange, DateTime<Utc>>) -> TFut + Send + 'static,
    TFut: std::future::Future<
            Output = Result<Vec<Trade<QuoteAsset, InstrumentNameExchange>>, UnindexedClientError>,
        > + Send,
{
    spawn_account_poller_with_interval(
        exchange,
        symbols,
        Duration::from_secs(5),
        fetch_snapshot,
        fetch_trades,
    )
}

pub fn spawn_account_poller_with_interval<S, SFut, T, TFut>(
    exchange: ExchangeId,
    symbols: Vec<InstrumentNameExchange>,
    poll_interval: Duration,
    fetch_snapshot: S,
    fetch_trades: T,
) -> BoxStream<'static, UnindexedAccountEvent>
where
    S: Fn() -> SFut + Send + 'static,
    SFut: std::future::Future<Output = Result<UnindexedAccountSnapshot, UnindexedClientError>> + Send,
    T: Fn(HashMap<InstrumentNameExchange, DateTime<Utc>>) -> TFut + Send + 'static,
    TFut: std::future::Future<
            Output = Result<Vec<Trade<QuoteAsset, InstrumentNameExchange>>, UnindexedClientError>,
        > + Send,
{
    let (tx, rx) = mpsc::unbounded_channel();

    tokio::spawn(async move {
        // shortcut: REST polling every 5s instead of User Data Stream WebSocket; upgrade to WS listenKey if sub-second fill latency is needed.
        let mut interval = tokio::time::interval(poll_interval);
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

            let poll_started_at = Utc::now();
            let poll_since_map = build_symbol_poll_since(&trade_cursors);
            match fetch_trades(poll_since_map).await {
                Ok(trades) => {
                    for trade in filter_new_trades(trades, &mut trade_cursors, global_since) {
                        let event = AccountEvent::new(exchange, AccountEventKind::Trade(trade));
                        if tx.send(event).is_err() {
                            return;
                        }
                    }
                    advance_idle_trade_cursors(&mut trade_cursors, poll_started_at);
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
        let btc = InstrumentNameExchange::new("BTCUSDT");
        let eth = InstrumentNameExchange::new("ETHUSDT");
        let tracker = SeenTradeTracker::new(t0);
        assert_eq!(tracker.last_time(), t0);
        assert!(tracker.record(&btc, t1, TradeId::new("1")));
        assert!(!tracker.record(&btc, t1, TradeId::new("1")));
        // Same numeric TradeId on a different symbol must NOT be deduplicated
        assert!(tracker.record(&eth, t1, TradeId::new("1")));
        assert_eq!(tracker.last_time(), t1);
        for i in 2..=2100 {
            assert!(tracker.record(&btc, t1, TradeId::new(i.to_string())));
        }
        assert_eq!(tracker.inner.lock().unwrap().2.len(), SeenTradeTracker::MAX_ENTRIES);
    }

    #[tokio::test]
    async fn test_reduce_only_cid_tagging_and_open_order_tracker() {
        use rust_decimal_macros::dec;
        for name in ["grid", "smart_dca", "trend_momentum"] {
            let sid = StrategyId::new(name);
            let ro_cid = tagged_client_order_id_for_order(&sid, true);
            assert!(ro_cid.0.len() <= 36);
            assert!(is_close_client_order_id(&ro_cid.0));
            assert_eq!(strategy_id_from_cid(&ro_cid.0), sid);

            let open_cid = tagged_client_order_id_for_order(&sid, false);
            assert!(!is_close_client_order_id(&open_cid.0));
            assert_eq!(strategy_id_from_cid(&open_cid.0), sid);
        }

        let tracker = OpenOrderTracker::default();
        let make_order = |cid: &str, active: bool| {
            let state = if active {
                OrderState::Active(ActiveOrderState::Open(Open::new(
                    OrderId::new("10"),
                    Utc::now(),
                    dec!(0),
                )))
            } else {
                OrderState::Inactive(InactiveOrderState::Cancelled(Cancelled::new(
                    OrderId::new("10"),
                    Utc::now(),
                )))
            };
            Order::new(
                OrderKey::new(
                    ExchangeId::BinanceSpot,
                    InstrumentNameExchange::new("BTCUSDT"),
                    StrategyId::new("grid"),
                    ClientOrderId::new(cid),
                ),
                Side::Buy,
                dec!(50000),
                dec!(0.1),
                OrderKind::Limit,
                TimeInForce::GoodUntilCancelled { post_only: false },
                state,
            )
        };
        // UDS adds an order mid-window -> reconcile with fetch_started_at in the future expires it
        tracker.apply_order_snapshot(&make_order("grid_mid", true));
        let later = Utc::now() + chrono::Duration::seconds(1);
        let disappeared = tracker.reconcile(&[], later);
        assert_eq!(disappeared.len(), 1);
        assert_eq!(disappeared[0].key.cid, ClientOrderId::new("grid_mid"));

        // Order recorded AFTER fetch_started_at must NOT be expired by a stale snapshot
        let stale_fetch_start = Utc::now() - chrono::Duration::seconds(1);
        tracker.apply_order_snapshot(&make_order("grid_race", true));
        assert!(tracker.reconcile(&[], stale_fetch_start).is_empty());
        // Later reconcile expires it if still absent
        assert_eq!(
            tracker
                .reconcile(&[], Utc::now() + chrono::Duration::seconds(1))
                .len(),
            1
        );

        // UDS terminal removes it before reconcile -> no duplicate disappeared event
        tracker.apply_order_snapshot(&make_order("grid_done", true));
        tracker.apply_order_snapshot(&make_order("grid_done", false));
        assert!(
            tracker
                .reconcile(&[], Utc::now() + chrono::Duration::seconds(1))
                .is_empty()
        );

        // resync_account_state filters out terminal_cids so stale open orders aren't resurrected
        let terminal = TerminalOrderTracker::default();
        terminal.record_terminal(ClientOrderId::new("grid_closed"));
        let (tx, mut rx) = mpsc::unbounded_channel();
        let stale_open = Order::new(
            OrderKey::new(
                ExchangeId::BinanceSpot,
                InstrumentNameExchange::new("BTCUSDT"),
                StrategyId::new("grid"),
                ClientOrderId::new("grid_closed"),
            ),
            Side::Buy,
            dec!(50000),
            dec!(0.1),
            OrderKind::Limit,
            TimeInForce::GoodUntilCancelled { post_only: false },
            Open::new(OrderId::new("99"), Utc::now(), dec!(0)),
        );
        assert!(
            resync_account_state(
                ExchangeId::BinanceSpot,
                &[InstrumentNameExchange::new("BTCUSDT")],
                &tracker,
                &terminal,
                &tx,
                async { Ok(Vec::new()) },
                async move { Ok(vec![stale_open]) },
                "Test",
            )
            .await
        );
        let ev = rx.try_recv().expect("snapshot event");
        match ev.kind {
            AccountEventKind::Snapshot(snap) => {
                assert!(snap.instruments.iter().all(|i| i.orders.is_empty()));
            }
            other => panic!("expected Snapshot, got {other:?}"),
        }
    }

    #[test]
    fn test_per_symbol_poll_since_and_pagination_helpers() {
        let t0 = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let t1 = DateTime::from_timestamp(1_700_000_100, 0).unwrap();
        let btc = InstrumentNameExchange::new("BTCUSDT");
        let eth = InstrumentNameExchange::new("ETHUSDT");
        let mut cursors = HashMap::new();
        cursors.insert(btc.clone(), (t1, HashSet::new()));
        cursors.insert(eth.clone(), (t0, HashSet::new()));

        let since_map = build_symbol_poll_since(&cursors);
        assert_eq!(since_map.get(&btc), Some(&(t1 - chrono::Duration::seconds(5))));
        assert_eq!(since_map.get(&eth), Some(&(t0 - chrono::Duration::seconds(5))));

        let poll_started = DateTime::from_timestamp(1_700_000_200, 0).unwrap();
        advance_idle_trade_cursors(&mut cursors, poll_started);
        assert_eq!(cursors.get(&eth).unwrap().0, poll_started - chrono::Duration::seconds(5));
        assert_eq!(cursors.get(&btc).unwrap().0, poll_started - chrono::Duration::seconds(5));

        assert_eq!(next_trade_page_from_id(499, 500, Some(999)), None);
        assert_eq!(next_trade_page_from_id(500, 500, Some(999)), Some(1000));
        assert_eq!(next_trade_page_from_id(500, 500, None), None);
    }

    #[tokio::test]
    async fn test_spawn_account_poller_passes_per_symbol_since_and_advances_untraded() {
        use ::futures::StreamExt;
        use rust_decimal_macros::dec;
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        use tokio::sync::Notify;

        let btc = InstrumentNameExchange::new("BTCUSDT");
        let eth = InstrumentNameExchange::new("ETHUSDT");
        let calls = Arc::new(AtomicUsize::new(0));
        let recorded = Arc::new(Mutex::new(Vec::<HashMap<InstrumentNameExchange, DateTime<Utc>>>::new()));
        let notify = Arc::new(Notify::new());
        let recorded_bg = Arc::clone(&recorded);
        let calls_bg = Arc::clone(&calls);
        let notify_bg = Arc::clone(&notify);
        let btc_trade_ts = Utc::now() + chrono::Duration::seconds(20);

        let mut stream = spawn_account_poller_with_interval(
            ExchangeId::BinanceSpot,
            vec![btc.clone(), eth.clone()],
            Duration::from_millis(20),
            || async {
                Ok(build_account_snapshot(
                    ExchangeId::BinanceSpot,
                    Vec::new(),
                    &[],
                    Vec::new(),
                ))
            },
            move |since_map| {
                let rec = Arc::clone(&recorded_bg);
                let n = Arc::clone(&notify_bg);
                let c = calls_bg.fetch_add(1, Ordering::SeqCst);
                let btc_sym = InstrumentNameExchange::new("BTCUSDT");
                async move {
                    rec.lock().unwrap().push(since_map);
                    n.notify_one();
                    if c == 0 {
                        Ok(vec![Trade {
                            id: TradeId::new("t1"),
                            order_id: OrderId::new("o1"),
                            instrument: btc_sym,
                            strategy: StrategyId::new("grid"),
                            time_exchange: btc_trade_ts,
                            side: Side::Buy,
                            price: dec!(50000),
                            quantity: dec!(0.01),
                            fees: AssetFees::quote_fees(dec!(0)),
                        }])
                    } else {
                        Err(UnindexedClientError::AccountSnapshot("stop".into()))
                    }
                }
            },
        );

        let drain = tokio::spawn(async move { while stream.next().await.is_some() {} });
        for _ in 0..2 {
            tokio::time::timeout(Duration::from_secs(2), notify.notified())
                .await
                .expect("poller should complete 2 trade polls");
        }
        drain.abort();

        let rec = recorded.lock().unwrap();
        assert!(rec.len() >= 2);
        assert!(rec[0].contains_key(&btc) && rec[0].contains_key(&eth));
        assert!(rec[1].contains_key(&btc) && rec[1].contains_key(&eth));
        // Untraded ETHUSDT must not pin BTCUSDT's cursor
        assert!(rec[1][&btc] > rec[0][&btc]);
    }
}
