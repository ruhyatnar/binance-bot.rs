use crate::execution::{
    BinanceExecutionConfig, MAX_TRADE_PAGES, OpenOrderTracker, SeenTradeTracker,
    TRADE_PAGE_LIMIT, TerminalOrderTracker, backfill_outage_trades, build_account_snapshot,
    build_rest_config, build_ws_api_config, cancel_error, cancel_ok, classify_open_response,
    classify_order_error, clone_order_key, is_close_client_order_id, is_transport_error,
    next_trade_page_from_id, parse_dec, parse_open_order, parse_order_snapshot, parse_trade_row,
    resolve_cancel_id, resync_account_state, spawn_account_poller,
};
use anyhow::Result;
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
use binance_sdk::{
    config::ConfigurationWebsocketStreams,
    derivatives_trading_usds_futures::{
        DerivativesTradingUsdsFuturesRestApi, DerivativesTradingUsdsFuturesWsApi,
        DerivativesTradingUsdsFuturesWsStreams,
        rest_api::{
            AccountTradeListParams, CancelOrderParams, ChangeInitialLeverageParams,
            ChangeMarginTypeMarginTypeEnum, ChangeMarginTypeParams, CurrentAllOpenOrdersParams,
            FuturesAccountBalanceV2Params, GetCurrentPositionModeParams, NewOrderParams,
            NewOrderReduceOnlyEnum, NewOrderSideEnum, NewOrderTimeInForceEnum, NewOrderTypeEnum,
            RestApi,
        },
        websocket_api::{
            CancelOrderParams as WsCancelOrderParams,
            FuturesAccountBalanceV2Params as WsFuturesAccountBalanceV2Params,
            KeepaliveUserDataStreamParams, NewOrderParams as WsNewOrderParams,
            NewOrderReduceOnlyEnum as WsNewOrderReduceOnlyEnum,
            NewOrderSideEnum as WsNewOrderSideEnum,
            NewOrderTimeInForceEnum as WsNewOrderTimeInForceEnum,
            NewOrderTypeEnum as WsNewOrderTypeEnum,
            PositionInformationV2Params as WsPositionInformationV2Params,
            QueryOrderParams as WsQueryOrderParams, StartUserDataStreamParams, WebsocketApi,
        },
        websocket_streams::{
            OrderTradeUpdate, UserDataStreamEventsResponse, WebsocketStreams as FuturesWsStreams,
        },
    },
};
use chrono::{DateTime, Utc};
use futures::stream::BoxStream;
use rust_decimal::Decimal;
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
pub struct BinanceFuturesClient {
    config: BinanceExecutionConfig,
    rest: RestApi,
    ws: Arc<Mutex<Option<(u64, WebsocketApi)>>>,
    ws_gen: Arc<AtomicU64>,
    terminal_cids: Arc<TerminalOrderTracker>,
    open_tracker: Arc<OpenOrderTracker>,
}

impl std::fmt::Debug for BinanceFuturesClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BinanceFuturesClient")
            .field("testnet", &self.config.testnet)
            .finish()
    }
}

impl BinanceFuturesClient {
    fn build_rest(config: &BinanceExecutionConfig) -> RestApi {
        let conf = build_rest_config(config);
        if config.testnet {
            DerivativesTradingUsdsFuturesRestApi::testnet(conf)
        } else {
            DerivativesTradingUsdsFuturesRestApi::production(conf)
        }
    }

    async fn get_ws_with_gen(&self) -> Result<(u64, WebsocketApi)> {
        let mut guard = self.ws.lock().await;
        if let Some((gen_id, conn)) = guard.as_ref()
            && conn.is_connected().await
        {
            return Ok((*gen_id, conn.clone()));
        }
        let old = guard.take().map(|(_, c)| c);
        let conf = build_ws_api_config(&self.config);
        let handle = if self.config.testnet {
            DerivativesTradingUsdsFuturesWsApi::testnet(conf)
        } else {
            DerivativesTradingUsdsFuturesWsApi::production(conf)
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

    pub async fn is_hedge_mode(&self) -> Result<bool> {
        let resp = self
            .rest
            .get_current_position_mode(GetCurrentPositionModeParams::default())
            .await?;
        let data = resp.data().await?;
        Ok(data.dual_side_position == Some(true))
    }

    pub async fn disconnect_ws(&self) {
        let removed = self.ws.lock().await.take().map(|(_, c)| c);
        if let Some(old) = removed {
            let _ = old.disconnect().await;
        }
    }

    pub async fn configure_instrument_leverage(&self, symbol: &str) -> Result<()> {
        let sym = symbol.to_uppercase();
        let margin_type = if self.config.futures_isolated {
            ChangeMarginTypeMarginTypeEnum::Isolated
        } else {
            ChangeMarginTypeMarginTypeEnum::Crossed
        };

        if let Ok(params) = ChangeMarginTypeParams::builder(sym.clone(), margin_type).build() {
            // Binance returns error if margin type is already set; log at debug level.
            if let Err(err) = self.rest.change_margin_type(params).await {
                debug!(symbol = %sym, ?err, "change_margin_type response");
            }
        }

        let lev = i64::from(self.config.futures_leverage.max(1));
        let params = ChangeInitialLeverageParams::builder(sym.clone(), lev).build()?;
        self.rest.change_initial_leverage(params).await?;
        Ok(())
    }

    pub async fn query_order_ws(&self, symbol: &str, order_id: i64) -> Result<Option<String>> {
        let (ws_gen, ws) = self.get_ws_with_gen().await?;
        let params = WsQueryOrderParams::builder(symbol.to_uppercase())
            .order_id(order_id)
            .build()?;
        let resp = match ws.query_order(params).await {
            Ok(r) => r,
            Err(e) => {
                let msg = e.to_string();
                self.clear_ws_if_transport(ws_gen, &msg).await;
                return Err(e);
            }
        };
        let data = match resp.data() {
            Ok(d) => d,
            Err(e) => {
                let msg = e.to_string();
                self.clear_ws_if_transport(ws_gen, &msg).await;
                return Err(e.into());
            }
        };
        Ok(data.status)
    }

    pub async fn fetch_positions_ws(&self) -> Result<Vec<(String, Side, Decimal, Decimal)>> {
        let (ws_gen, ws) = self.get_ws_with_gen().await?;
        let resp = match ws
            .position_information_v2(WsPositionInformationV2Params::default())
            .await
        {
            Ok(r) => r,
            Err(e) => {
                self.clear_ws_if_transport(ws_gen, &e.to_string()).await;
                return Err(e);
            }
        };
        let rows = match resp.data() {
            Ok(d) => d,
            Err(e) => {
                self.clear_ws_if_transport(ws_gen, &e.to_string()).await;
                return Err(e.into());
            }
        };
        let mut out = Vec::new();
        for p in rows {
            let Some(sym) = p.symbol else { continue };
            let amt = parse_dec(p.position_amt.as_deref());
            if amt.is_zero() {
                continue;
            }
            let side = if amt > Decimal::ZERO { Side::Buy } else { Side::Sell };
            let entry = parse_dec(p.entry_price.as_deref());
            out.push((sym.to_uppercase(), side, amt.abs(), entry));
        }
        Ok(out)
    }

    async fn clear_ws_if_transport(&self, expected_gen: u64, err_msg: &str) {
        if is_transport_error(err_msg) {
            self.clear_ws_gen(expected_gen).await;
        }
    }

    fn map_balance_row(
        asset: Option<String>,
        total_s: Option<&str>,
        avail_s: Option<&str>,
        wanted: &HashSet<String>,
        now: DateTime<Utc>,
    ) -> Option<AssetBalance<AssetNameExchange>> {
        let asset_name = asset?;
        if !wanted.is_empty() && !wanted.contains(&asset_name.to_uppercase()) {
            return None;
        }
        let total = parse_dec(total_s);
        let free = avail_s
            .and_then(|s| s.parse::<Decimal>().ok())
            .unwrap_or(total);
        Some(AssetBalance::new(
            AssetNameExchange::new(asset_name.to_lowercase()),
            Balance::new(total, free),
            now,
        ))
    }

    async fn connect_uds_stream(
        &self,
        wanted_assets: &[String],
        tx: &mpsc::UnboundedSender<UnindexedAccountEvent>,
        uds_seen: &Arc<SeenTradeTracker>,
    ) -> Result<(FuturesWsStreams, Box<dyn std::any::Any + Send>)> {
        let (ws_gen, ws) = self.get_ws_with_gen().await?;
        let resp = match ws
            .start_user_data_stream(StartUserDataStreamParams::default())
            .await
        {
            Ok(r) => r,
            Err(e) => {
                self.clear_ws_if_transport(ws_gen, &e.to_string()).await;
                return Err(e);
            }
        };
        let data = match resp.data() {
            Ok(d) => d,
            Err(e) => {
                self.clear_ws_if_transport(ws_gen, &e.to_string()).await;
                return Err(e.into());
            }
        };
        let listen_key = data
            .listen_key
            .ok_or_else(|| anyhow::anyhow!("missing Futures listenKey"))?;
        let stream_conf = ConfigurationWebsocketStreams::builder().build()?;
        let handle = if self.config.testnet {
            DerivativesTradingUsdsFuturesWsStreams::testnet(stream_conf)
        } else {
            DerivativesTradingUsdsFuturesWsStreams::production(stream_conf)
        };
        let ws_streams = handle.connect().await?;
        let uds_stream = ws_streams.user_data(listen_key, None).await?;

        let wanted: HashSet<String> = wanted_assets.iter().cloned().collect();
        let tx_msg = tx.clone();
        let terminal_bg = Arc::clone(&self.terminal_cids);
        let seen_bg = Arc::clone(uds_seen);
        let open_bg = Arc::clone(&self.open_tracker);
        uds_stream.on_message(move |event| match event {
            UserDataStreamEventsResponse::OrderTradeUpdate(upd) => {
                if let Some(trade) = parse_futures_order_trade_update(&upd) {
                    let _ = seen_bg.record(&trade.instrument, trade.time_exchange, trade.id.clone());
                    let _ = tx_msg.send(AccountEvent::new(
                        Self::EXCHANGE,
                        AccountEventKind::Trade(trade),
                    ));
                }
                if let Some(order) = parse_futures_order_trade_update_order(&upd) {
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
            UserDataStreamEventsResponse::AccountUpdate(acc) => {
                let now = acc
                    .e_uppercase
                    .and_then(DateTime::from_timestamp_millis)
                    .unwrap_or_else(Utc::now);
                if let Some(a) = acc.a {
                    for b in a.b_uppercase.unwrap_or_default() {
                        // Note: `cw` is Cross Wallet Balance (isolated available balance is tracked separately by Binance).
                        if let Some(bal) = Self::map_balance_row(
                            b.a,
                            b.wb.as_deref(),
                            b.cw.as_deref(),
                            &wanted,
                            now,
                        ) {
                            let _ = tx_msg.send(AccountEvent::new(
                                Self::EXCHANGE,
                                AccountEventKind::BalanceSnapshot(Snapshot(bal)),
                            ));
                        }
                    }
                }
            }
            _ => {}
        });

        Ok((ws_streams, Box::new(uds_stream)))
    }

    async fn fetch_balances_rest(
        &self,
        wanted: &HashSet<String>,
    ) -> Result<Vec<AssetBalance<AssetNameExchange>>, UnindexedClientError> {
        let resp = self
            .rest
            .futures_account_balance_v2(FuturesAccountBalanceV2Params::default())
            .await
            .map_err(|e| UnindexedClientError::AccountSnapshot(e.to_string()))?;
        let data = resp
            .data()
            .await
            .map_err(|e| UnindexedClientError::AccountSnapshot(e.to_string()))?;

        let now = Utc::now();
        Ok(data
            .into_iter()
            .filter_map(|b| {
                Self::map_balance_row(
                    b.asset,
                    b.balance.as_deref(),
                    b.available_balance.as_deref(),
                    wanted,
                    now,
                )
            })
            .collect())
    }
}

pub(crate) fn build_ws_new_order_params(
    symbol: String,
    request: &OrderRequestOpen<ExchangeId, &InstrumentNameExchange>,
) -> std::result::Result<WsNewOrderParams, String> {
    let side = match request.state.side {
        Side::Buy => WsNewOrderSideEnum::Buy,
        Side::Sell => WsNewOrderSideEnum::Sell,
    };
    let order_type = match request.state.kind {
        OrderKind::Market => WsNewOrderTypeEnum::Market,
        OrderKind::Limit => WsNewOrderTypeEnum::Limit,
    };
    let mut builder = WsNewOrderParams::builder(symbol, side, order_type)
        .quantity(request.state.quantity)
        .new_client_order_id(request.key.cid.0.to_string());
    if is_close_client_order_id(&request.key.cid.0) {
        builder = builder.reduce_only(WsNewOrderReduceOnlyEnum::True);
    }
    if request.state.kind == OrderKind::Limit {
        builder = builder
            .price(request.state.price)
            .time_in_force(match request.state.time_in_force {
                TimeInForce::GoodUntilCancelled { .. } => WsNewOrderTimeInForceEnum::Gtc,
                TimeInForce::ImmediateOrCancel => WsNewOrderTimeInForceEnum::Ioc,
                TimeInForce::FillOrKill => WsNewOrderTimeInForceEnum::Fok,
                _ => WsNewOrderTimeInForceEnum::Gtc,
            });
    }
    builder.build().map_err(|e| e.to_string())
}

pub(crate) fn build_rest_new_order_params(
    symbol: String,
    request: &OrderRequestOpen<ExchangeId, &InstrumentNameExchange>,
) -> std::result::Result<NewOrderParams, String> {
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
    if is_close_client_order_id(&request.key.cid.0) {
        builder = builder.reduce_only(NewOrderReduceOnlyEnum::True);
    }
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
    builder.build().map_err(|e| e.to_string())
}

pub fn parse_futures_order_trade_update(
    upd: &OrderTradeUpdate,
) -> Option<Trade<QuoteAsset, InstrumentNameExchange>> {
    let o = upd.o.as_ref()?;
    if !matches!(o.x.as_deref(), Some("TRADE" | "CALCULATED")) {
        return None;
    }
    let symbol = o.s.clone()?;
    parse_trade_row(
        o.t,
        o.i,
        symbol,
        o.t_uppercase.or(upd.t_uppercase).or(upd.e_uppercase),
        o.s_uppercase.as_deref() != Some("SELL"),
        o.l_uppercase.as_deref(),
        o.l.as_deref(),
        o.n.as_deref(),
        o.n_uppercase.as_deref(),
        o.c.as_deref(),
    )
}

pub fn parse_futures_order_trade_update_order(
    upd: &OrderTradeUpdate,
) -> Option<Order<ExchangeId, InstrumentNameExchange, OrderState<AssetNameExchange, InstrumentNameExchange>>>
{
    let o = upd.o.as_ref()?;
    parse_order_snapshot(
        ExchangeId::BinanceFuturesUsd,
        o.s.clone(),
        o.c.clone(),
        None,
        o.i,
        o.s_uppercase.as_deref(),
        o.o.as_deref(),
        o.p.as_deref(),
        o.q.as_deref(),
        o.z.as_deref(),
        o.x_uppercase.as_deref(),
        None,
        o.t_uppercase.or(upd.t_uppercase).or(upd.e_uppercase),
    )
}

impl ExecutionClient for BinanceFuturesClient {
    const EXCHANGE: ExchangeId = ExchangeId::BinanceFuturesUsd;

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
        let wanted_assets: Vec<String> = assets.iter().map(|a| a.as_ref().to_uppercase()).collect();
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
                warn!(?err, "Futures startup open_orders seed failed");
            }
        }

        if let Ok((ws_streams, keep_uds)) = self
            .connect_uds_stream(&wanted_assets, &tx, &uds_seen)
            .await
        {
            info!(
                testnet = self.config.testnet,
                "Futures User Data Stream subscribed via WebSocket"
            );

            let client_bg = self.clone();
            let assets_bg = assets.to_vec();
            let instruments_bg = instruments.to_vec();
            tokio::spawn(async move {
                let mut cur_streams = ws_streams;
                let mut _keep_uds = keep_uds;
                let mut keepalive = tokio::time::interval(Duration::from_secs(1800));
                keepalive.tick().await;
                let mut reconcile = tokio::time::interval(Duration::from_secs(60));
                reconcile.tick().await;
                let mut health = tokio::time::interval(Duration::from_secs(15));
                health.tick().await;
                let mut pending_outage_since: Option<DateTime<Utc>> = None;

                'outer: loop {
                    tokio::select! {
                        _ = tx.closed() => break 'outer,
                        _ = keepalive.tick() => {
                            let ok = match client_bg.get_ws_with_gen().await {
                                Ok((ws_gen, ws)) => match ws.keepalive_user_data_stream(KeepaliveUserDataStreamParams::default()).await {
                                    Ok(_) => true,
                                    Err(e) => {
                                        client_bg.clear_ws_if_transport(ws_gen, &e.to_string()).await;
                                        false
                                    }
                                },
                                Err(_) => false,
                            };
                            if !ok {
                                warn!("Futures WS user data stream keepalive failed, reconnecting UDS");
                                let since = uds_seen.last_time() - chrono::Duration::seconds(5);
                                pending_outage_since = Some(pending_outage_since.map_or(since, |p| p.min(since)));
                                let _ = cur_streams.disconnect().await;
                                match client_bg.connect_uds_stream(&wanted_assets, &tx, &uds_seen).await {
                                    Ok((next_s, next_u)) => {
                                        cur_streams = next_s;
                                        _keep_uds = next_u;
                                        if !resync_account_state(
                                            Self::EXCHANGE,
                                            &instruments_bg,
                                            &client_bg.open_tracker,
                                            &client_bg.terminal_cids,
                                            &tx,
                                            client_bg.fetch_balances(&assets_bg),
                                            client_bg.fetch_open_orders(&instruments_bg),
                                            "Futures",
                                        ).await {
                                            break 'outer;
                                        }
                                        if !backfill_outage_trades(
                                            Self::EXCHANGE,
                                            &mut pending_outage_since,
                                            &uds_seen,
                                            &tx,
                                            |s| client_bg.fetch_trades(s),
                                            "Futures UDS keepalive",
                                        ).await {
                                            break 'outer;
                                        }
                                    }
                                    Err(err) => {
                                        warn!(?err, "Futures WS user data stream keepalive reconnect failed");
                                    }
                                }
                            }
                        }
                        _ = health.tick() => {
                            if !cur_streams.is_connected().await {
                                warn!("Futures WS user data stream disconnected, reconnecting UDS");
                                let since = uds_seen.last_time() - chrono::Duration::seconds(5);
                                pending_outage_since = Some(pending_outage_since.map_or(since, |p| p.min(since)));
                                let _ = cur_streams.disconnect().await;
                                match client_bg.connect_uds_stream(&wanted_assets, &tx, &uds_seen).await {
                                    Ok((next_s, next_u)) => {
                                        cur_streams = next_s;
                                        _keep_uds = next_u;
                                        if !resync_account_state(
                                            Self::EXCHANGE,
                                            &instruments_bg,
                                            &client_bg.open_tracker,
                                            &client_bg.terminal_cids,
                                            &tx,
                                            client_bg.fetch_balances(&assets_bg),
                                            client_bg.fetch_open_orders(&instruments_bg),
                                            "Futures",
                                        ).await {
                                            break 'outer;
                                        }
                                        if !backfill_outage_trades(
                                            Self::EXCHANGE,
                                            &mut pending_outage_since,
                                            &uds_seen,
                                            &tx,
                                            |s| client_bg.fetch_trades(s),
                                            "Futures UDS",
                                        ).await {
                                            break 'outer;
                                        }
                                        info!("Futures WS User Data Stream reconnected");
                                    }
                                    Err(err) => {
                                        warn!(?err, "Futures WS user data stream health reconnect failed");
                                    }
                                }
                            } else if !backfill_outage_trades(
                                Self::EXCHANGE,
                                &mut pending_outage_since,
                                &uds_seen,
                                &tx,
                                |s| client_bg.fetch_trades(s),
                                "Futures UDS",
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
                                "Futures",
                            ).await {
                                break 'outer;
                            }
                            if !backfill_outage_trades(
                                Self::EXCHANGE,
                                &mut pending_outage_since,
                                &uds_seen,
                                &tx,
                                |s| client_bg.fetch_trades(s),
                                "Futures reconcile",
                            ).await {
                                break 'outer;
                            }
                        }
                    }
                }
                let _ = cur_streams.disconnect().await;
                debug!("Futures WS User Data Stream task stopped");
            });

            return Ok(Box::pin(UnboundedReceiverStream::new(rx)));
        }

        warn!("Futures WS User Data Stream unavailable, falling back to REST poller");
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
            let mut ws_builder = WsCancelOrderParams::builder(symbol.clone());
            match resolve_cancel_id(&request) {
                Ok(order_id) => ws_builder = ws_builder.order_id(order_id),
                Err(cid) => ws_builder = ws_builder.orig_client_order_id(cid),
            }
            let params = match ws_builder.build() {
                Ok(p) => p,
                Err(e) => return Some(cancel_error(key, e)),
            };
            return match ws.cancel_order(params).await {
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

        warn!(symbol = %symbol, "Futures WS unavailable for cancel_order, falling back to REST");
        let mut builder = CancelOrderParams::builder(symbol);
        match resolve_cancel_id(&request) {
            Ok(order_id) => builder = builder.order_id(order_id),
            Err(cid) => builder = builder.orig_client_order_id(cid),
        }
        let params = match builder.build() {
            Ok(p) => p,
            Err(e) => return Some(cancel_error(key, e)),
        };

        match self.rest.cancel_order(params).await {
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
            match build_ws_new_order_params(symbol, &request) {
                Ok(params) => match ws.new_order(params).await {
                    Ok(resp) => match resp.data() {
                        Ok(data) => classify_open_response(
                            data.status.as_deref(),
                            data.order_id,
                            data.executed_qty.as_deref(),
                            request.state.quantity,
                            data.update_time,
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
            warn!(symbol = %symbol, "Futures WS unavailable for open_order, falling back to REST");
            match build_rest_new_order_params(symbol, &request) {
                Ok(params) => match self.rest.new_order(params).await {
                    Ok(resp) => match resp.data().await {
                        Ok(data) => classify_open_response(
                            data.status.as_deref(),
                            data.order_id,
                            data.executed_qty.as_deref(),
                            request.state.quantity,
                            data.update_time,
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
            match ws
                .futures_account_balance_v2(WsFuturesAccountBalanceV2Params::default())
                .await
            {
                Ok(resp) => match resp.data() {
                    Ok(data) => {
                        let now = Utc::now();
                        return Ok(data
                            .into_iter()
                            .filter_map(|b| {
                                Self::map_balance_row(
                                    b.asset,
                                    b.balance.as_deref(),
                                    b.available_balance.as_deref(),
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
            warn!("Futures WS futures_account_balance_v2 failed, falling back to REST");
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
        let mut data = Vec::new();
        if !wanted.is_empty() && wanted.len() <= 10 {
            for sym in &wanted {
                let params = CurrentAllOpenOrdersParams::builder()
                    .symbol(sym.clone())
                    .build()
                    .map_err(|e| UnindexedClientError::AccountSnapshot(e.to_string()))?;
                let resp = self
                    .rest
                    .current_all_open_orders(params)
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
                .current_all_open_orders(CurrentAllOpenOrdersParams::default())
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

    async fn fetch_trades(
        &self,
        time_since: DateTime<Utc>,
    ) -> Result<Vec<Trade<QuoteAsset, InstrumentNameExchange>>, UnindexedClientError> {
        self.fetch_trades_for_symbols(&HashMap::new(), time_since).await
    }
}

impl BinanceFuturesClient {
    async fn fetch_trades_for_symbols(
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
                let mut builder = AccountTradeListParams::builder(upper.clone())
                    .limit(TRADE_PAGE_LIMIT as i64);
                builder = match from_id {
                    Some(id) => builder.from_id(id),
                    None => builder.start_time(start_ms),
                };
                let params = builder
                    .build()
                    .map_err(|e| UnindexedClientError::AccountSnapshot(e.to_string()))?;
                let resp = self
                    .rest
                    .account_trade_list(params)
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
                    let is_buy = t.buyer == Some(true) || t.side.as_deref() == Some("BUY");
                    if let Some(tr) = parse_trade_row(
                        t.id,
                        t.order_id,
                        symbol,
                        t.time,
                        is_buy,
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
                        warn!(symbol = %upper, max_pages = MAX_TRADE_PAGES, "Futures account_trade_list hit MAX_TRADE_PAGES; truncating");
                        break;
                    }
                    None => break,
                }
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use barter_execution::order::id::{ClientOrderId, OrderId};
    use barter_execution::order::state::InactiveOrderState;
    use barter_execution::trade::TradeId;
    use binance_sdk::derivatives_trading_usds_futures::websocket_streams::OrderTradeUpdateO;
    use rust_decimal_macros::dec;

    #[test]
    fn test_parse_futures_order_trade_update() {
        let mut upd = OrderTradeUpdate::default();
        let mut inner = OrderTradeUpdateO {
            x: Some("NEW".into()),
            s: Some("BTCUSDT".into()),
            ..Default::default()
        };
        upd.o = Some(Box::new(inner.clone()));
        assert!(parse_futures_order_trade_update(&upd).is_none());

        inner.x = Some("TRADE".into());
        inner.s_uppercase = Some("BUY".into());
        inner.c = Some("dca_ro_123".into());
        inner.i = Some(3001);
        inner.t = Some(4002);
        inner.l = Some("0.002".into());
        inner.l_uppercase = Some("61500.0".into());
        inner.n = Some("0.05".into());
        inner.n_uppercase = Some("USDT".into());
        inner.t_uppercase = Some(1_700_000_000_000);
        upd.o = Some(Box::new(inner));

        let trade = parse_futures_order_trade_update(&upd).expect("should parse TRADE");
        assert_eq!(trade.id, TradeId::new("4002"));
        assert_eq!(trade.order_id, OrderId::new("3001"));
        assert_eq!(trade.instrument, InstrumentNameExchange::new("BTCUSDT"));
        assert_eq!(
            trade.strategy,
            barter_execution::order::id::StrategyId::new("smart_dca")
        );
        assert_eq!(trade.side, Side::Buy);
        assert_eq!(trade.price, dec!(61500.0));
        assert_eq!(trade.quantity, dec!(0.002));
        assert_eq!(trade.fees.fees, dec!(0.05));
    }

    #[test]
    fn test_parse_futures_order_trade_update_order_terminal_states() {
        let mut upd = OrderTradeUpdate::default();
        let mut inner = OrderTradeUpdateO {
            s: Some("ETHUSDT".into()),
            c: Some("fut-cid-1".into()),
            i: Some(777),
            x_uppercase: Some("FILLED".into()),
            ..Default::default()
        };
        upd.o = Some(Box::new(inner.clone()));

        let filled = parse_futures_order_trade_update_order(&upd).expect("FILLED");
        assert!(matches!(filled.state, OrderState::Inactive(InactiveOrderState::FullyFilled)));
        assert_eq!(filled.key.cid, ClientOrderId::new("fut-cid-1"));

        inner.x_uppercase = Some("EXPIRED".into());
        upd.o = Some(Box::new(inner));
        let expired = parse_futures_order_trade_update_order(&upd).expect("EXPIRED");
        assert!(matches!(expired.state, OrderState::Inactive(InactiveOrderState::Expired)));
    }

    #[test]
    fn test_parse_futures_calculated_liquidation_trade() {
        let mut upd = OrderTradeUpdate::default();
        let inner = OrderTradeUpdateO {
            x: Some("CALCULATED".into()),
            s: Some("BTCUSDT".into()),
            s_uppercase: Some("SELL".into()),
            i: Some(9001),
            t: Some(9002),
            l: Some("0.01".into()),
            l_uppercase: Some("58000.0".into()),
            ..Default::default()
        };
        upd.o = Some(Box::new(inner));

        let trade = parse_futures_order_trade_update(&upd).expect("should parse CALCULATED");
        assert_eq!(trade.side, Side::Sell);
        assert_eq!(trade.quantity, dec!(0.01));
    }

    #[test]
    fn test_build_futures_order_params_sets_reduce_only_for_close_and_dca_tp_cids() {
        use barter_execution::order::id::StrategyId;
        use barter_execution::order::request::RequestOpen;

        let inst = InstrumentNameExchange::new("BTCUSDT");
        let make_req = |cid: &str, strat: &str| {
            OrderRequestOpen::new(
                barter_execution::order::OrderKey::new(
                    ExchangeId::BinanceFuturesUsd,
                    &inst,
                    StrategyId::new(strat),
                    ClientOrderId::new(cid),
                ),
                RequestOpen::new(
                    Side::Sell,
                    dec!(60000),
                    dec!(0.01),
                    OrderKind::Market,
                    TimeInForce::ImmediateOrCancel,
                ),
            )
        };

        for (cid, strat, expect_ro) in [
            ("cls_123", "router", true),
            ("dca_ro_123", "smart_dca", true),
            ("dca_123", "smart_dca", false),
            ("grid_123", "grid", false),
        ] {
            let req = make_req(cid, strat);
            let ws_p = build_ws_new_order_params("BTCUSDT".into(), &req).expect("ws params");
            let rest_p = build_rest_new_order_params("BTCUSDT".into(), &req).expect("rest params");
            assert_eq!(
                matches!(ws_p.reduce_only, Some(WsNewOrderReduceOnlyEnum::True)),
                expect_ro
            );
            assert_eq!(
                matches!(rest_p.reduce_only, Some(NewOrderReduceOnlyEnum::True)),
                expect_ro
            );
        }
    }
}
