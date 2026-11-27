use crate::execution::{
    BinanceExecutionConfig, MAX_TRADE_PAGES, OpenOrderTracker, SeenTradeTracker,
    TRADE_PAGE_LIMIT, TerminalOrderTracker, backfill_outage_trades, build_account_snapshot,
    build_rest_config, build_ws_api_config, cancel_error, cancel_ok, classify_open_response,
    classify_order_error, clone_order_key, is_transport_error, next_trade_page_from_id, parse_dec,
    parse_open_order, parse_order_snapshot, parse_trade_row, resolve_cancel_id,
    resync_account_state, spawn_account_poller,
};
use barter_execution::{
    AccountEvent, AccountEventKind, UnindexedAccountEvent, UnindexedAccountSnapshot,
    balance::{AssetBalance, Balance},
    client::ExecutionClient,
    error::UnindexedClientError,
    order::{
        Order, OrderKind, TimeInForce,
        request::{OrderRequestCancel, OrderRequestOpen, UnindexedOrderResponseCancel},
        state::{Open, OrderState},
    },
    trade::Trade,
};
use barter_instrument::{
    Side,
    asset::{QuoteAsset, name::AssetNameExchange},
    exchange::ExchangeId,
    instrument::name::InstrumentNameExchange,
};
use barter_integration::collection::snapshot::Snapshot;
use binance_sdk::spot::{
    SpotRestApi, SpotWsApi,
    rest_api::{
        DeleteOrderParams, GetAccountParams, GetOpenOrdersParams, MyTradesParams, NewOrderParams,
        NewOrderSideEnum, NewOrderTimeInForceEnum, NewOrderTypeEnum, RestApi,
    },
    websocket_api::{
        AccountStatusParams, ExecutionReport, MyTradesParams as WsMyTradesParams,
        OpenOrdersStatusParams, OrderCancelParams, OrderPlaceParams, OrderPlaceSideEnum,
        OrderPlaceTimeInForceEnum, OrderPlaceTypeEnum, UserDataStreamEventsResponse,
        UserDataStreamSubscribeSignatureParams, WebsocketApi,
    },
};
use chrono::{DateTime, Utc};
use futures::stream::BoxStream;
use std::collections::{HashMap, HashSet};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;
use tokio::sync::{Mutex, mpsc};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tracing::{debug, info, warn};

#[derive(Clone)]
pub struct BinanceSpotClient {
    config: BinanceExecutionConfig,
    rest: RestApi,
    ws: Arc<Mutex<Option<(u64, WebsocketApi)>>>,
    ws_gen: Arc<AtomicU64>,
    terminal_cids: Arc<TerminalOrderTracker>,
    open_tracker: Arc<OpenOrderTracker>,
}

impl std::fmt::Debug for BinanceSpotClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BinanceSpotClient")
            .field("testnet", &self.config.testnet)
            .finish()
    }
}

impl BinanceSpotClient {
    fn build_rest(config: &BinanceExecutionConfig) -> RestApi {
        let conf = build_rest_config(config);
        if config.testnet {
            SpotRestApi::testnet(conf)
        } else {
            SpotRestApi::production(conf)
        }
    }

    async fn get_ws_with_gen(&self) -> anyhow::Result<(u64, WebsocketApi)> {
        let mut guard = self.ws.lock().await;
        if let Some((gen_id, conn)) = guard.as_ref()
            && conn.is_connected().await
        {
            return Ok((*gen_id, conn.clone()));
        }
        let old = guard.take().map(|(_, c)| c);
        let conf = build_ws_api_config(&self.config);
        let handle = if self.config.testnet {
            SpotWsApi::testnet(conf)
        } else {
            SpotWsApi::production(conf)
        };
        let conn = handle.connect().await?;
        let next_gen = self.ws_gen.fetch_add(1, Ordering::Relaxed) + 1;
        *guard = Some((next_gen, conn.clone()));
        drop(guard);
        if let Some(old_conn) = old {
            let _ = old_conn.disconnect().await;
        }
        Ok((next_gen, conn))
    }

    async fn clear_ws_gen(&self, expected_gen: u64) {
        let removed = {
            let mut guard = self.ws.lock().await;
            match guard.as_ref() {
                Some((g, _)) if *g == expected_gen => guard.take().map(|(_, c)| c),
                _ => None,
            }
        };
        if let Some(old) = removed {
            let _ = old.disconnect().await;
        }
    }

    async fn clear_ws_if_transport(&self, expected_gen: u64, err_msg: &str) {
        if is_transport_error(err_msg) {
            self.clear_ws_gen(expected_gen).await;
        }
    }

    async fn connect_uds_stream(
        &self,
        wanted_assets: &HashSet<String>,
        tx: &mpsc::UnboundedSender<UnindexedAccountEvent>,
        uds_seen: &Arc<SeenTradeTracker>,
    ) -> anyhow::Result<(u64, WebsocketApi, Box<dyn std::any::Any + Send>)> {
        let (ws_gen, ws) = self.get_ws_with_gen().await?;
        let (_resp, uds_stream) = match ws
            .user_data_stream_subscribe_signature(UserDataStreamSubscribeSignatureParams::default())
            .await
        {
            Ok(res) => res,
            Err(err) => {
                self.clear_ws_if_transport(ws_gen, &err.to_string()).await;
                return Err(err);
            }
        };

        let wanted_assets = wanted_assets.clone();
        let tx_msg = tx.clone();
        let terminal_bg = Arc::clone(&self.terminal_cids);
        let seen_bg = Arc::clone(uds_seen);
        let open_bg = Arc::clone(&self.open_tracker);
        uds_stream.on_message(move |event| match event {
            UserDataStreamEventsResponse::ExecutionReport(rep) => {
                if let Some(trade) = parse_spot_execution_report_trade(&rep) {
                    let _ = seen_bg.record(&trade.instrument, trade.time_exchange, trade.id.clone());
                    let _ = tx_msg.send(AccountEvent::new(
                        Self::EXCHANGE,
                        AccountEventKind::Trade(trade),
                    ));
                }
                if let Some(order) = parse_spot_execution_report_order(&rep) {
                    open_bg.apply_order_snapshot(&order);
                    if matches!(order.state, OrderState::Inactive(_)) {
                        terminal_bg.record_terminal(order.key.cid.clone());
                    }
                    let _ = tx_msg.send(AccountEvent::new(
                        Self::EXCHANGE,
                        AccountEventKind::OrderSnapshot(Snapshot(order)),
                    ));
                }
            }
            UserDataStreamEventsResponse::OutboundAccountPosition(pos) => {
                let now = pos
                    .e_uppercase
                    .and_then(DateTime::from_timestamp_millis)
                    .unwrap_or_else(Utc::now);
                for b in pos.b_uppercase.unwrap_or_default() {
                    if let Some(bal) = Self::map_balance_row(
                        b.a,
                        b.f.as_deref(),
                        b.l.as_deref(),
                        &wanted_assets,
                        now,
                    ) {
                        let _ = tx_msg.send(AccountEvent::new(
                            Self::EXCHANGE,
                            AccountEventKind::BalanceSnapshot(Snapshot(bal)),
                        ));
                    }
                }
            }
            _ => {}
        });

        Ok((ws_gen, ws, Box::new(uds_stream)))
    }

    fn map_balance_row(
        asset: Option<String>,
        free: Option<&str>,
        locked: Option<&str>,
        wanted: &HashSet<String>,
        now: DateTime<Utc>,
    ) -> Option<AssetBalance<AssetNameExchange>> {
        let asset_name = asset?;
        if !wanted.is_empty() && !wanted.contains(&asset_name.to_uppercase()) {
            return None;
        }
        let f = parse_dec(free);
        let l = parse_dec(locked);
        Some(AssetBalance::new(
            AssetNameExchange::new(asset_name.to_lowercase()),
            Balance::new(f + l, f),
            now,
        ))
    }

    async fn fetch_balances_rest(
        &self,
        wanted: &HashSet<String>,
    ) -> Result<Vec<AssetBalance<AssetNameExchange>>, UnindexedClientError> {
        let resp = self
            .rest
            .get_account(GetAccountParams::default())
            .await
            .map_err(|e| UnindexedClientError::AccountSnapshot(e.to_string()))?;
        let data = resp
            .data()
            .await
            .map_err(|e| UnindexedClientError::AccountSnapshot(e.to_string()))?;

        let now = Utc::now();
        Ok(data
            .balances
            .unwrap_or_default()
            .into_iter()
            .filter_map(|b| {
                Self::map_balance_row(b.asset, b.free.as_deref(), b.locked.as_deref(), wanted, now)
            })
            .collect())
    }

    async fn fetch_open_orders_rest(
        &self,
        wanted: &HashSet<String>,
    ) -> Result<Vec<Order<ExchangeId, InstrumentNameExchange, Open>>, UnindexedClientError> {
        let mut data = Vec::new();
        if !wanted.is_empty() && wanted.len() <= 10 {
            for sym in wanted {
                let params = GetOpenOrdersParams::builder()
                    .symbol(sym.clone())
                    .build()
                    .map_err(|e| UnindexedClientError::AccountSnapshot(e.to_string()))?;
                let resp = self
                    .rest
                    .get_open_orders(params)
                    .await
                    .map_err(|e| UnindexedClientError::AccountSnapshot(e.to_string()))?;
                let mut rows = resp
                    .data()
                    .await
                    .map_err(|e| UnindexedClientError::AccountSnapshot(e.to_string()))?;
                data.append(&mut rows);
            }
        } else {
            let resp = self
                .rest
                .get_open_orders(GetOpenOrdersParams::default())
                .await
                .map_err(|e| UnindexedClientError::AccountSnapshot(e.to_string()))?;
            data = resp
                .data()
                .await
                .map_err(|e| UnindexedClientError::AccountSnapshot(e.to_string()))?;
        }

        let mut out = Vec::new();
        for o in data {
            let Some(sym) = o.symbol else { continue };
            if !wanted.is_empty() && !wanted.contains(&sym.to_uppercase()) {
                continue;
            }
            out.push(parse_open_order(
                Self::EXCHANGE,
                sym,
                o.side.as_deref(),
                o.r#type.as_deref(),
                o.price.as_deref(),
                o.orig_qty.as_deref(),
                o.executed_qty.as_deref(),
                o.time,
                o.client_order_id,
                o.order_id,
            ));
        }
        Ok(out)
    }

    async fn fetch_trades_rest_for_symbols(
        &self,
        since_by_symbol: &HashMap<InstrumentNameExchange, DateTime<Utc>>,
        default_since: DateTime<Utc>,
    ) -> Result<Vec<Trade<QuoteAsset, InstrumentNameExchange>>, UnindexedClientError> {
        let mut out = Vec::new();
        for sym in &self.config.symbols {
            let upper = sym.to_uppercase();
            let start_ms = since_by_symbol
                .get(&InstrumentNameExchange::new(upper.clone()))
                .or_else(|| since_by_symbol.get(&InstrumentNameExchange::new(sym.clone())))
                .copied()
                .unwrap_or(default_since)
                .timestamp_millis();
            let mut from_id: Option<i64> = None;
            for page in 0..MAX_TRADE_PAGES {
                let mut builder = MyTradesParams::builder(upper.clone()).limit(TRADE_PAGE_LIMIT as i32);
                builder = match from_id {
                    Some(id) => builder.from_id(id),
                    None => builder.start_time(start_ms),
                };
                let params = builder
                    .build()
                    .map_err(|e| UnindexedClientError::AccountSnapshot(e.to_string()))?;
                let resp = self
                    .rest
                    .my_trades(params)
                    .await
                    .map_err(|e| UnindexedClientError::AccountSnapshot(e.to_string()))?;
                let items = resp
                    .data()
                    .await
                    .map_err(|e| UnindexedClientError::AccountSnapshot(e.to_string()))?;

                let page_len = items.len();
                let mut max_id: Option<i64> = None;
                for t in items {
                    if let Some(id) = t.id {
                        max_id = Some(max_id.map_or(id, |m| m.max(id)));
                    }
                    let symbol = t.symbol.unwrap_or_else(|| sym.clone());
                    if let Some(tr) = parse_trade_row(
                        t.id,
                        t.order_id,
                        symbol,
                        t.time,
                        t.is_buyer == Some(true),
                        t.price.as_deref(),
                        t.qty.as_deref(),
                        t.commission.as_deref(),
                        t.commission_asset.as_deref(),
                        None,
                    ) {
                        out.push(tr);
                    }
                }
                match next_trade_page_from_id(page_len, TRADE_PAGE_LIMIT, max_id) {
                    Some(next) if page + 1 < MAX_TRADE_PAGES => from_id = Some(next),
                    Some(_) => {
                        warn!(symbol = %upper, max_pages = MAX_TRADE_PAGES, "Spot REST my_trades hit MAX_TRADE_PAGES; truncating");
                        break;
                    }
                    None => break,
                }
            }
        }
        Ok(out)
    }

    async fn fetch_trades_for_symbols(
        &self,
        since_by_symbol: &HashMap<InstrumentNameExchange, DateTime<Utc>>,
        default_since: DateTime<Utc>,
    ) -> Result<Vec<Trade<QuoteAsset, InstrumentNameExchange>>, UnindexedClientError> {
        if let Ok((ws_gen, ws)) = self.get_ws_with_gen().await {
            let mut out = Vec::new();
            let mut ws_ok = true;
            'sym_loop: for sym in &self.config.symbols {
                let upper = sym.to_uppercase();
                let start_ms = since_by_symbol
                    .get(&InstrumentNameExchange::new(upper.clone()))
                    .or_else(|| since_by_symbol.get(&InstrumentNameExchange::new(sym.clone())))
                    .copied()
                    .unwrap_or(default_since)
                    .timestamp_millis();
                let mut from_id: Option<i32> = None;
                for page in 0..MAX_TRADE_PAGES {
                    let mut builder =
                        WsMyTradesParams::builder(upper.clone()).limit(TRADE_PAGE_LIMIT as i32);
                    builder = match from_id {
                        Some(id) => builder.from_id(id),
                        None => builder.start_time(start_ms),
                    };
                    let Ok(params) = builder.build() else {
                        ws_ok = false;
                        break 'sym_loop;
                    };
                    let resp = match ws.my_trades(params).await {
                        Ok(r) => r,
                        Err(e) => {
                            self.clear_ws_if_transport(ws_gen, &e.to_string()).await;
                            ws_ok = false;
                            break 'sym_loop;
                        }
                    };
                    let items = match resp.data() {
                        Ok(d) => d,
                        Err(e) => {
                            self.clear_ws_if_transport(ws_gen, &e.to_string()).await;
                            ws_ok = false;
                            break 'sym_loop;
                        }
                    };
                    let page_len = items.len();
                    let mut max_id: Option<i64> = None;
                    for t in items {
                        if let Some(id) = t.id {
                            max_id = Some(max_id.map_or(id, |m| m.max(id)));
                        }
                        let symbol = t.symbol.unwrap_or_else(|| sym.clone());
                        if let Some(tr) = parse_trade_row(
                            t.id,
                            t.order_id,
                            symbol,
                            t.time,
                            t.is_buyer == Some(true),
                            t.price.as_deref(),
                            t.qty.as_deref(),
                            t.commission.as_deref(),
                            t.commission_asset.as_deref(),
                            None,
                        ) {
                            out.push(tr);
                        }
                    }
                    match next_trade_page_from_id(page_len, TRADE_PAGE_LIMIT, max_id) {
                        Some(next) if page + 1 < MAX_TRADE_PAGES => match i32::try_from(next) {
                            Ok(next_i32) => from_id = Some(next_i32),
                            Err(_) => {
                                ws_ok = false;
                                break 'sym_loop;
                            }
                        },
                        Some(_) => {
                            warn!(symbol = %upper, max_pages = MAX_TRADE_PAGES, "Spot WS my_trades hit MAX_TRADE_PAGES; truncating");
                            break;
                        }
                        None => break,
                    }
                }
            }
            if ws_ok {
                return Ok(out);
            }
            warn!("Spot WS my_trades failed, falling back to REST");
        }
        self.fetch_trades_rest_for_symbols(since_by_symbol, default_since)
            .await
    }
}

pub fn parse_spot_execution_report_trade(
    rep: &ExecutionReport,
) -> Option<Trade<QuoteAsset, InstrumentNameExchange>> {
    if rep.x.as_deref() != Some("TRADE") {
        return None;
    }
    let symbol = rep.s.clone()?;
    let cid = rep
        .c
        .as_deref()
        .filter(|s| !s.is_empty())
        .or(rep.c_uppercase.as_deref());
    parse_trade_row(
        rep.t,
        rep.i,
        symbol,
        rep.t_uppercase.or(rep.e_uppercase),
        rep.s_uppercase.as_deref() != Some("SELL"),
        rep.l_uppercase.as_deref(),
        rep.l.as_deref(),
        rep.n.as_deref(),
        rep.n_uppercase.as_ref().and_then(|o| o.as_deref()),
        cid,
    )
}

pub fn parse_spot_execution_report_order(
    rep: &ExecutionReport,
) -> Option<Order<ExchangeId, InstrumentNameExchange, OrderState<AssetNameExchange, InstrumentNameExchange>>>
{
    parse_order_snapshot(
        ExchangeId::BinanceSpot,
        rep.s.clone(),
        rep.c.clone(),
        rep.c_uppercase.clone(),
        rep.i,
        rep.s_uppercase.as_deref(),
        rep.o.as_deref(),
        rep.p.as_deref(),
        rep.q.as_deref(),
        rep.z.as_deref(),
        rep.x_uppercase.as_deref(),
        rep.r.as_deref(),
        rep.t_uppercase.or(rep.e_uppercase),
    )
}

impl ExecutionClient for BinanceSpotClient {
    const EXCHANGE: ExchangeId = ExchangeId::BinanceSpot;

    type Config = BinanceExecutionConfig;
    type AccountStream = BoxStream<'static, UnindexedAccountEvent>;

    fn new(config: Self::Config) -> Self {
        let rest = Self::build_rest(&config);
        Self {
            config,
            rest,
            ws: Arc::new(Mutex::new(None)),
            ws_gen: Arc::new(AtomicU64::new(0)),
            terminal_cids: Arc::new(TerminalOrderTracker::default()),
            open_tracker: Arc::new(OpenOrderTracker::default()),
        }
    }

    async fn account_snapshot(
        &self,
        assets: &[AssetNameExchange],
        instruments: &[InstrumentNameExchange],
    ) -> Result<UnindexedAccountSnapshot, UnindexedClientError> {
        let balances = self.fetch_balances(assets).await?;
        let open_orders = self.fetch_open_orders(instruments).await?;
        Ok(build_account_snapshot(
            Self::EXCHANGE,
            balances,
            instruments,
            open_orders,
        ))
    }

    async fn account_stream(
        &self,
        assets: &[AssetNameExchange],
        instruments: &[InstrumentNameExchange],
    ) -> Result<Self::AccountStream, UnindexedClientError> {
        let (tx, rx) = mpsc::unbounded_channel();
        let wanted_assets: HashSet<String> =
            assets.iter().map(|a| a.as_ref().to_uppercase()).collect();
        let uds_seen = Arc::new(SeenTradeTracker::new(Utc::now()));
        match self.fetch_open_orders(instruments).await {
            Ok(initial_open) => {
                let filtered: Vec<_> = initial_open
                    .into_iter()
                    .filter(|o| !self.terminal_cids.is_terminal(&o.key.cid))
                    .collect();
                self.open_tracker.seed(&filtered);
            }
            Err(err) => {
                warn!(?err, "Spot startup open_orders seed failed");
            }
        }

        match self
            .connect_uds_stream(&wanted_assets, &tx, &uds_seen)
            .await
        {
            Ok((init_gen, init_ws, init_uds)) => {
                info!(
                    testnet = self.config.testnet,
                    "Spot User Data Stream subscribed via WebSocket API"
                );

                let client_bg = self.clone();
                let assets_bg = assets.to_vec();
                let instruments_bg = instruments.to_vec();
                tokio::spawn(async move {
                    let mut cur_gen = init_gen;
                    let mut cur_ws = init_ws;
                    let mut _keep_uds = init_uds;
                    let mut reconcile = tokio::time::interval(Duration::from_secs(60));
                    reconcile.tick().await;
                    let mut health = tokio::time::interval(Duration::from_secs(10));
                    health.tick().await;
                    let mut pending_outage_since: Option<DateTime<Utc>> = None;

                    'outer: loop {
                        tokio::select! {
                            _ = tx.closed() => break 'outer,
                            _ = health.tick() => {
                                if !cur_ws.is_connected().await {
                                    warn!("Spot WS User Data Stream disconnected, reconnecting UDS");
                                    let since = uds_seen.last_time() - chrono::Duration::seconds(5);
                                    pending_outage_since = Some(pending_outage_since.map_or(since, |p| p.min(since)));
                                    client_bg.clear_ws_gen(cur_gen).await;
                                    match client_bg.connect_uds_stream(&wanted_assets, &tx, &uds_seen).await {
                                        Ok((next_gen, next_ws, next_uds)) => {
                                            cur_gen = next_gen;
                                            cur_ws = next_ws;
                                            _keep_uds = next_uds;
                                            if !resync_account_state(
                                                Self::EXCHANGE,
                                                &instruments_bg,
                                                &client_bg.open_tracker,
                                                &client_bg.terminal_cids,
                                                &tx,
                                                client_bg.fetch_balances(&assets_bg),
                                                client_bg.fetch_open_orders(&instruments_bg),
                                                "Spot",
                                            ).await {
                                                break 'outer;
                                            }
                                            if !backfill_outage_trades(
                                                Self::EXCHANGE,
                                                &mut pending_outage_since,
                                                &uds_seen,
                                                &tx,
                                                |s| client_bg.fetch_trades(s),
                                                "Spot UDS",
                                            ).await {
                                                break 'outer;
                                            }
                                            info!("Spot WS User Data Stream reconnected");
                                        }
                                        Err(err) => {
                                            warn!(?err, "Spot WS User Data Stream reconnect failed; will retry");
                                        }
                                    }
                                } else if !backfill_outage_trades(
                                    Self::EXCHANGE,
                                    &mut pending_outage_since,
                                    &uds_seen,
                                    &tx,
                                    |s| client_bg.fetch_trades(s),
                                    "Spot UDS",
                                ).await {
                                    break 'outer;
                                }
                            }
                            _ = reconcile.tick() => {
                                if !resync_account_state(
                                    Self::EXCHANGE,
                                    &instruments_bg,
                                    &client_bg.open_tracker,
                                    &client_bg.terminal_cids,
                                    &tx,
                                    client_bg.fetch_balances(&assets_bg),
                                    client_bg.fetch_open_orders(&instruments_bg),
                                    "Spot",
                                ).await {
                                    break 'outer;
                                }
                                if !backfill_outage_trades(
                                    Self::EXCHANGE,
                                    &mut pending_outage_since,
                                    &uds_seen,
                                    &tx,
                                    |s| client_bg.fetch_trades(s),
                                    "Spot reconcile",
                                ).await {
                                    break 'outer;
                                }
                            }
                        }
                    }
                    debug!("Spot WS User Data Stream task stopped");
                });

                return Ok(Box::pin(UnboundedReceiverStream::new(rx)));
            }
            Err(err) => {
                warn!(?err, "Spot WS User Data Stream subscribe failed, falling back to REST poller");
            }
        }

        let c1 = self.clone();
        let c2 = self.clone();
        let assets = assets.to_vec();
        let instruments_vec = instruments.to_vec();
        let instruments_poll = instruments_vec.clone();
        Ok(spawn_account_poller(
            Self::EXCHANGE,
            instruments_poll,
            move || {
                let c = c1.clone();
                let a = assets.clone();
                let i = instruments_vec.clone();
                async move { c.account_snapshot(&a, &i).await }
            },
            move |since_map| {
                let c = c2.clone();
                let fallback = Utc::now() - chrono::Duration::seconds(60);
                async move { c.fetch_trades_for_symbols(&since_map, fallback).await }
            },
        ))
    }

    async fn cancel_order(
        &self,
        request: OrderRequestCancel<ExchangeId, &InstrumentNameExchange>,
    ) -> Option<UnindexedOrderResponseCancel> {
        let symbol = request.key.instrument.name().to_uppercase();
        let key = clone_order_key(&request.key);

        if let Ok((ws_gen, ws)) = self.get_ws_with_gen().await {
            let mut ws_builder = OrderCancelParams::builder(symbol.clone());
            match resolve_cancel_id(&request) {
                Ok(order_id) => ws_builder = ws_builder.order_id(order_id),
                Err(cid) => ws_builder = ws_builder.orig_client_order_id(cid),
            }
            let params = match ws_builder.build() {
                Ok(p) => p,
                Err(e) => return Some(cancel_error(key, e)),
            };
            return match ws.order_cancel(params).await {
                Ok(resp) => match resp.data() {
                    Ok(data) => Some(cancel_ok(key, data.order_id)),
                    Err(e) => {
                        let msg = e.to_string();
                        self.clear_ws_if_transport(ws_gen, &msg).await;
                        Some(cancel_error(key, msg))
                    }
                },
                Err(e) => {
                    let msg = e.to_string();
                    self.clear_ws_if_transport(ws_gen, &msg).await;
                    Some(cancel_error(key, msg))
                }
            };
        }

        warn!(symbol = %symbol, "Spot WS unavailable for cancel_order, falling back to REST");
        let mut builder = DeleteOrderParams::builder(symbol);
        match resolve_cancel_id(&request) {
            Ok(order_id) => builder = builder.order_id(order_id),
            Err(cid) => builder = builder.orig_client_order_id(cid),
        }
        let params = match builder.build() {
            Ok(p) => p,
            Err(e) => return Some(cancel_error(key, e)),
        };

        match self.rest.delete_order(params).await {
            Ok(resp) => match resp.data().await {
                Ok(data) => Some(cancel_ok(key, data.order_id)),
                Err(e) => Some(cancel_error(key, e)),
            },
            Err(e) => Some(cancel_error(key, e)),
        }
    }

    async fn open_order(
        &self,
        request: OrderRequestOpen<ExchangeId, &InstrumentNameExchange>,
    ) -> Option<
        Order<
            ExchangeId,
            InstrumentNameExchange,
            Result<Open, barter_execution::error::UnindexedOrderError>,
        >,
    > {
        let symbol = request.key.instrument.name().to_uppercase();
        let key = clone_order_key(&request.key);

        let state = if let Ok((ws_gen, ws)) = self.get_ws_with_gen().await {
            let side = match request.state.side {
                Side::Buy => OrderPlaceSideEnum::Buy,
                Side::Sell => OrderPlaceSideEnum::Sell,
            };
            let order_type = match request.state.kind {
                OrderKind::Market => OrderPlaceTypeEnum::Market,
                OrderKind::Limit => OrderPlaceTypeEnum::Limit,
            };
            let mut builder = OrderPlaceParams::builder(symbol, side, order_type)
                .quantity(request.state.quantity)
                .new_client_order_id(request.key.cid.0.to_string());

            if request.state.kind == OrderKind::Limit {
                builder = builder
                    .price(request.state.price)
                    .time_in_force(match request.state.time_in_force {
                        TimeInForce::GoodUntilCancelled { .. } => OrderPlaceTimeInForceEnum::Gtc,
                        TimeInForce::ImmediateOrCancel => OrderPlaceTimeInForceEnum::Ioc,
                        TimeInForce::FillOrKill => OrderPlaceTimeInForceEnum::Fok,
                        _ => OrderPlaceTimeInForceEnum::Gtc,
                    });
            }

            match builder.build() {
                Ok(params) => match ws.order_place(params).await {
                    Ok(resp) => match resp.data() {
                        Ok(data) => classify_open_response(
                            data.status.as_deref(),
                            data.order_id,
                            data.executed_qty.as_deref(),
                            request.state.quantity,
                            data.transact_time,
                            &key,
                        ),
                        Err(e) => {
                            let msg = e.to_string();
                            self.clear_ws_if_transport(ws_gen, &msg).await;
                            Err(classify_order_error(msg))
                        }
                    },
                    Err(e) => {
                        let msg = e.to_string();
                        self.clear_ws_if_transport(ws_gen, &msg).await;
                        Err(classify_order_error(msg))
                    }
                },
                Err(e) => Err(classify_order_error(e)),
            }
        } else {
            warn!(symbol = %symbol, "Spot WS unavailable for open_order, falling back to REST");
            let side = match request.state.side {
                Side::Buy => NewOrderSideEnum::Buy,
                Side::Sell => NewOrderSideEnum::Sell,
            };
            let order_type = match request.state.kind {
                OrderKind::Market => NewOrderTypeEnum::Market,
                OrderKind::Limit => NewOrderTypeEnum::Limit,
            };
            let mut builder = NewOrderParams::builder(symbol, side, order_type)
                .quantity(request.state.quantity)
                .new_client_order_id(request.key.cid.0.to_string());

            if request.state.kind == OrderKind::Limit {
                builder = builder
                    .price(request.state.price)
                    .time_in_force(match request.state.time_in_force {
                        TimeInForce::GoodUntilCancelled { .. } => NewOrderTimeInForceEnum::Gtc,
                        TimeInForce::ImmediateOrCancel => NewOrderTimeInForceEnum::Ioc,
                        TimeInForce::FillOrKill => NewOrderTimeInForceEnum::Fok,
                        _ => NewOrderTimeInForceEnum::Gtc,
                    });
            }

            match builder.build() {
                Ok(params) => match self.rest.new_order(params).await {
                    Ok(resp) => match resp.data().await {
                        Ok(data) => classify_open_response(
                            data.status.as_deref(),
                            data.order_id,
                            data.executed_qty.as_deref(),
                            request.state.quantity,
                            data.transact_time,
                            &key,
                        ),
                        Err(e) => Err(classify_order_error(e)),
                    },
                    Err(e) => Err(classify_order_error(e)),
                },
                Err(e) => Err(classify_order_error(e)),
            }
        };

        if let Ok(ref open) = state
            && open.filled_quantity < request.state.quantity
        {
            if self.terminal_cids.is_terminal(&key.cid) {
                return None;
            }
            self.open_tracker.record_open(Order::new(
                key.clone(),
                request.state.side,
                request.state.price,
                request.state.quantity,
                request.state.kind,
                request.state.time_in_force,
                open.clone(),
            ));
        }

        Some(Order::new(
            key,
            request.state.side,
            request.state.price,
            request.state.quantity,
            request.state.kind,
            request.state.time_in_force,
            state,
        ))
    }

    async fn fetch_balances(
        &self,
        assets: &[AssetNameExchange],
    ) -> Result<Vec<AssetBalance<AssetNameExchange>>, UnindexedClientError> {
        let wanted: HashSet<String> = assets.iter().map(|a| a.as_ref().to_uppercase()).collect();
        if let Ok((ws_gen, ws)) = self.get_ws_with_gen().await {
            match ws.account_status(AccountStatusParams::default()).await {
                Ok(resp) => match resp.data() {
                    Ok(data) => {
                        let now = Utc::now();
                        return Ok(data
                            .balances
                            .unwrap_or_default()
                            .into_iter()
                            .filter_map(|b| {
                                Self::map_balance_row(
                                    b.asset,
                                    b.free.as_deref(),
                                    b.locked.as_deref(),
                                    &wanted,
                                    now,
                                )
                            })
                            .collect());
                    }
                    Err(e) => self.clear_ws_if_transport(ws_gen, &e.to_string()).await,
                },
                Err(e) => self.clear_ws_if_transport(ws_gen, &e.to_string()).await,
            }
            warn!("Spot WS account_status failed, falling back to REST");
        }
        self.fetch_balances_rest(&wanted).await
    }

    async fn fetch_open_orders(
        &self,
        instruments: &[InstrumentNameExchange],
    ) -> Result<Vec<Order<ExchangeId, InstrumentNameExchange, Open>>, UnindexedClientError> {
        let wanted: HashSet<String> = instruments
            .iter()
            .map(|i| i.name().to_uppercase())
            .collect();
        if let Ok((ws_gen, ws)) = self.get_ws_with_gen().await {
            let mut data = Vec::new();
            let mut ws_ok = true;
            if !wanted.is_empty() && wanted.len() <= 10 {
                for sym in &wanted {
                    let Ok(params) = OpenOrdersStatusParams::builder().symbol(sym.clone()).build()
                    else {
                        ws_ok = false;
                        break;
                    };
                    match ws.open_orders_status(params).await {
                        Ok(resp) => match resp.data() {
                            Ok(mut rows) => data.append(&mut rows),
                            Err(e) => {
                                self.clear_ws_if_transport(ws_gen, &e.to_string()).await;
                                ws_ok = false;
                                break;
                            }
                        },
                        Err(e) => {
                            self.clear_ws_if_transport(ws_gen, &e.to_string()).await;
                            ws_ok = false;
                            break;
                        }
                    }
                }
            } else {
                match ws.open_orders_status(OpenOrdersStatusParams::default()).await {
                    Ok(resp) => match resp.data() {
                        Ok(rows) => data = rows,
                        Err(e) => {
                            self.clear_ws_if_transport(ws_gen, &e.to_string()).await;
                            ws_ok = false;
                        }
                    },
                    Err(e) => {
                        self.clear_ws_if_transport(ws_gen, &e.to_string()).await;
                        ws_ok = false;
                    }
                }
            }
            if ws_ok {
                let mut out = Vec::new();
                for o in data {
                    let Some(sym) = o.symbol else { continue };
                    if !wanted.is_empty() && !wanted.contains(&sym.to_uppercase()) {
                        continue;
                    }
                    out.push(parse_open_order(
                        Self::EXCHANGE,
                        sym,
                        o.side.as_deref(),
                        o.r#type.as_deref(),
                        o.price.as_deref(),
                        o.orig_qty.as_deref(),
                        o.executed_qty.as_deref(),
                        o.time,
                        o.client_order_id,
                        o.order_id,
                    ));
                }
                return Ok(out);
            }
            warn!("Spot WS open_orders_status failed, falling back to REST");
        }
        self.fetch_open_orders_rest(&wanted).await
    }

    async fn fetch_trades(
        &self,
        time_since: DateTime<Utc>,
    ) -> Result<Vec<Trade<QuoteAsset, InstrumentNameExchange>>, UnindexedClientError> {
        self.fetch_trades_for_symbols(&HashMap::new(), time_since).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use barter_execution::order::id::{ClientOrderId, OrderId};
    use barter_execution::order::state::InactiveOrderState;
    use barter_execution::trade::TradeId;
    use rust_decimal_macros::dec;

    #[test]
    fn test_parse_spot_execution_report_trade() {
        let mut rep = ExecutionReport {
            x: Some("NEW".into()),
            s: Some("BTCUSDT".into()),
            ..Default::default()
        };
        assert!(parse_spot_execution_report_trade(&rep).is_none());

        rep.x = Some("TRADE".into());
        rep.s_uppercase = Some("SELL".into());
        rep.c = Some("grid_abc".into());
        rep.i = Some(1001);
        rep.t = Some(2002);
        rep.l = Some("0.005".into());
        rep.l_uppercase = Some("65000.5".into());
        rep.n = Some("0.01".into());
        rep.n_uppercase = Some(Some("USDT".into()));
        rep.t_uppercase = Some(1_700_000_000_000);

        let trade = parse_spot_execution_report_trade(&rep).expect("should parse TRADE");
        assert_eq!(trade.id, TradeId::new("2002"));
        assert_eq!(trade.order_id, OrderId::new("1001"));
        assert_eq!(trade.instrument, InstrumentNameExchange::new("BTCUSDT"));
        assert_eq!(trade.strategy, barter_execution::order::id::StrategyId::new("grid"));
        assert_eq!(trade.side, Side::Sell);
        assert_eq!(trade.price, dec!(65000.5));
        assert_eq!(trade.quantity, dec!(0.005));
        assert_eq!(trade.fees.fees, dec!(0.01));
    }

    #[test]
    fn test_parse_spot_execution_report_order_terminal_states() {
        let mut rep = ExecutionReport {
            s: Some("BTCUSDT".into()),
            c: Some("cid-filled".into()),
            x_uppercase: Some("FILLED".into()),
            i: Some(1001),
            ..Default::default()
        };
        let filled = parse_spot_execution_report_order(&rep).expect("FILLED");
        assert!(matches!(filled.state, OrderState::Inactive(InactiveOrderState::FullyFilled)));
        assert_eq!(filled.key.cid, ClientOrderId::new("cid-filled"));

        rep.c = Some("cancel-req-id".into());
        rep.c_uppercase = Some("cid-orig".into());
        rep.x_uppercase = Some("CANCELED".into());
        let canceled = parse_spot_execution_report_order(&rep).expect("CANCELED");
        assert!(matches!(canceled.state, OrderState::Inactive(InactiveOrderState::Cancelled(_))));
        assert_eq!(canceled.key.cid, ClientOrderId::new("cid-orig"));
    }
}
