use crate::execution::{
    BinanceExecutionConfig, build_account_snapshot, build_rest_config, build_ws_api_config,
    cancel_error, cancel_ok, clone_order_key, parse_dec, parse_open_order, resolve_cancel_id,
    socket_order_err, spawn_account_poller,
};
use anyhow::Result;
use barter_execution::{
    AccountEvent, AccountEventKind, UnindexedAccountEvent, UnindexedAccountSnapshot,
    balance::{AssetBalance, Balance},
    client::ExecutionClient,
    error::UnindexedClientError,
    order::{
        Order, OrderKind, TimeInForce,
        id::{OrderId, StrategyId},
        request::{OrderRequestCancel, OrderRequestOpen, UnindexedOrderResponseCancel},
        state::Open,
    },
    trade::{AssetFees, Trade, TradeId},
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
            FuturesAccountBalanceV2Params, NewOrderParams, NewOrderSideEnum, NewOrderTimeInForceEnum,
            NewOrderTypeEnum, RestApi,
        },
        websocket_api::{
            CancelOrderParams as WsCancelOrderParams,
            FuturesAccountBalanceV2Params as WsFuturesAccountBalanceV2Params,
            KeepaliveUserDataStreamParams, NewOrderParams as WsNewOrderParams,
            NewOrderSideEnum as WsNewOrderSideEnum,
            NewOrderTimeInForceEnum as WsNewOrderTimeInForceEnum,
            NewOrderTypeEnum as WsNewOrderTypeEnum, StartUserDataStreamParams, WebsocketApi,
        },
        websocket_streams::{OrderTradeUpdate, UserDataStreamEventsResponse},
    },
};
use chrono::{DateTime, Utc};
use futures::stream::BoxStream;
use rust_decimal::Decimal;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, mpsc};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tracing::{debug, info, warn};

#[derive(Clone)]
pub struct BinanceFuturesClient {
    config: BinanceExecutionConfig,
    rest: RestApi,
    ws: Arc<Mutex<Option<WebsocketApi>>>,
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

    async fn get_ws(&self) -> Result<WebsocketApi> {
        let mut guard = self.ws.lock().await;
        if let Some(conn) = guard.as_ref() {
            if conn.is_connected().await {
                return Ok(conn.clone());
            }
        }
        let conf = build_ws_api_config(&self.config);
        let handle = if self.config.testnet {
            DerivativesTradingUsdsFuturesWsApi::testnet(conf)
        } else {
            DerivativesTradingUsdsFuturesWsApi::production(conf)
        };
        let conn = handle.connect().await?;
        *guard = Some(conn.clone());
        Ok(conn)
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

    async fn fetch_balances_rest(
        &self,
        wanted: &[String],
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
        let mut out = Vec::new();
        for b in data {
            let Some(asset_name) = b.asset else { continue };
            let upper = asset_name.to_uppercase();
            if !wanted.is_empty() && !wanted.contains(&upper) {
                continue;
            }
            let total = parse_dec(b.balance.as_deref());
            let free = b
                .available_balance
                .as_deref()
                .and_then(|s| s.parse::<Decimal>().ok())
                .unwrap_or(total);
            out.push(AssetBalance::new(
                AssetNameExchange::new(asset_name.to_lowercase()),
                Balance::new(total, free),
                now,
            ));
        }
        Ok(out)
    }
}

pub fn parse_futures_order_trade_update(
    upd: &OrderTradeUpdate,
) -> Option<Trade<QuoteAsset, InstrumentNameExchange>> {
    let o = upd.o.as_ref()?;
    if o.x.as_deref() != Some("TRADE") {
        return None;
    }
    let price = parse_dec(o.l_uppercase.as_deref());
    let quantity = parse_dec(o.l.as_deref());
    if price <= Decimal::ZERO || quantity <= Decimal::ZERO {
        return None;
    }
    let symbol = o.s.clone()?;
    let side = match o.s_uppercase.as_deref() {
        Some("SELL") => Side::Sell,
        _ => Side::Buy,
    };
    let time_exchange = o
        .t_uppercase
        .or(upd.t_uppercase)
        .or(upd.e_uppercase)
        .and_then(DateTime::from_timestamp_millis)
        .unwrap_or_else(Utc::now);

    Some(Trade {
        id: TradeId::new(o.t.map(|v| v.to_string()).unwrap_or_default()),
        order_id: OrderId::new(o.i.map(|v| v.to_string()).unwrap_or_default()),
        instrument: InstrumentNameExchange::new(symbol),
        strategy: StrategyId::new("unknown"),
        time_exchange,
        side,
        price,
        quantity,
        fees: AssetFees::quote_fees(parse_dec(o.n.as_deref())),
    })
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
        if let Ok(ws) = self.get_ws().await {
            if let Ok(resp) = ws
                .start_user_data_stream(StartUserDataStreamParams::default())
                .await
            {
                if let Ok(data) = resp.data() {
                    if let Some(listen_key) = data.listen_key {
                        if let Ok(stream_conf) = ConfigurationWebsocketStreams::builder().build() {
                            let ws_streams_handle = if self.config.testnet {
                                DerivativesTradingUsdsFuturesWsStreams::testnet(stream_conf)
                            } else {
                                DerivativesTradingUsdsFuturesWsStreams::production(stream_conf)
                            };
                            if let Ok(ws_streams) = ws_streams_handle.connect().await {
                                if let Ok(uds_stream) = ws_streams.user_data(listen_key, None).await
                                {
                                    info!(
                                        testnet = self.config.testnet,
                                        "Futures User Data Stream subscribed via WebSocket"
                                    );
                                    let (tx, rx) = mpsc::unbounded_channel();
                                    if let Ok(snapshot) =
                                        self.account_snapshot(assets, instruments).await
                                    {
                                        let _ = tx.send(AccountEvent::new(
                                            Self::EXCHANGE,
                                            AccountEventKind::Snapshot(snapshot),
                                        ));
                                    }

                                    let wanted_assets: Vec<String> = assets
                                        .iter()
                                        .map(|a| a.as_ref().to_uppercase())
                                        .collect();
                                    let tx_msg = tx.clone();
                                    uds_stream.on_message(move |event| match event {
                                        UserDataStreamEventsResponse::OrderTradeUpdate(upd) => {
                                            if let Some(trade) =
                                                parse_futures_order_trade_update(&upd)
                                            {
                                                let _ = tx_msg.send(AccountEvent::new(
                                                    Self::EXCHANGE,
                                                    AccountEventKind::Trade(trade),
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
                                                    let Some(asset_name) = b.a else { continue };
                                                    if !wanted_assets.is_empty()
                                                        && !wanted_assets
                                                            .contains(&asset_name.to_uppercase())
                                                    {
                                                        continue;
                                                    }
                                                    let total = parse_dec(b.wb.as_deref());
                                                    let free = b
                                                        .cw
                                                        .as_deref()
                                                        .and_then(|s| Decimal::from_str_exact(s).ok().or_else(|| s.parse().ok()))
                                                        .unwrap_or(total);
                                                    let bal = AssetBalance::new(
                                                        AssetNameExchange::new(
                                                            asset_name.to_lowercase(),
                                                        ),
                                                        Balance::new(total, free),
                                                        now,
                                                    );
                                                    let _ = tx_msg.send(AccountEvent::new(
                                                        Self::EXCHANGE,
                                                        AccountEventKind::BalanceSnapshot(
                                                            Snapshot(bal),
                                                        ),
                                                    ));
                                                }
                                            }
                                        }
                                        _ => {}
                                    });

                                    let client_bg = self.clone();
                                    let assets_bg = assets.to_vec();
                                    tokio::spawn(async move {
                                        let _keep_uds = uds_stream;
                                        let mut keepalive =
                                            tokio::time::interval(Duration::from_secs(1800));
                                        keepalive.tick().await;
                                        let mut reconcile =
                                            tokio::time::interval(Duration::from_secs(60));
                                        reconcile.tick().await;
                                        loop {
                                            tokio::select! {
                                                _ = tx.closed() => break,
                                                _ = keepalive.tick() => {
                                                    if let Err(err) = ws.keepalive_user_data_stream(KeepaliveUserDataStreamParams::default()).await {
                                                        warn!(?err, "Futures WS user data stream keepalive failed");
                                                    }
                                                }
                                                _ = reconcile.tick() => {
                                                    if let Ok(balances) = client_bg.fetch_balances(&assets_bg).await {
                                                        for bal in balances {
                                                            if tx.send(AccountEvent::new(
                                                                Self::EXCHANGE,
                                                                AccountEventKind::BalanceSnapshot(Snapshot(bal)),
                                                            )).is_err() {
                                                                return;
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                        let _ = ws_streams.disconnect().await;
                                        debug!("Futures WS User Data Stream task stopped");
                                    });

                                    return Ok(Box::pin(UnboundedReceiverStream::new(rx)));
                                }
                            }
                        }
                    }
                }
            }
        }

        warn!("Futures WS User Data Stream unavailable, falling back to REST poller");
        let c1 = self.clone();
        let c2 = self.clone();
        let assets = assets.to_vec();
        let instruments = instruments.to_vec();
        Ok(spawn_account_poller(
            Self::EXCHANGE,
            move || {
                let c = c1.clone();
                let a = assets.clone();
                let i = instruments.clone();
                async move { c.account_snapshot(&a, &i).await }
            },
            move |since| {
                let c = c2.clone();
                async move { c.fetch_trades(since).await }
            },
        ))
    }

    async fn cancel_order(
        &self,
        request: OrderRequestCancel<ExchangeId, &InstrumentNameExchange>,
    ) -> Option<UnindexedOrderResponseCancel> {
        let symbol = request.key.instrument.name().to_uppercase();
        let key = clone_order_key(&request.key);

        if let Ok(ws) = self.get_ws().await {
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
                    Err(e) => Some(cancel_error(key, e)),
                },
                Err(e) => Some(cancel_error(key, e)),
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

        let state = if let Ok(ws) = self.get_ws().await {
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

            match builder.build() {
                Ok(params) => match ws.new_order(params).await {
                    Ok(resp) => match resp.data() {
                        Ok(data) => {
                            let order_id = OrderId::new(
                                data.order_id
                                    .map(|v| v.to_string())
                                    .unwrap_or_else(|| key.cid.0.to_string()),
                            );
                            let filled = parse_dec(data.executed_qty.as_deref());
                            let time = data
                                .update_time
                                .and_then(DateTime::from_timestamp_millis)
                                .unwrap_or_else(Utc::now);
                            Ok(Open::new(order_id, time, filled))
                        }
                        Err(e) => Err(socket_order_err(e)),
                    },
                    Err(e) => Err(socket_order_err(e)),
                },
                Err(e) => Err(socket_order_err(e)),
            }
        } else {
            warn!(symbol = %symbol, "Futures WS unavailable for open_order, falling back to REST");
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
                        Ok(data) => {
                            let order_id = OrderId::new(
                                data.order_id
                                    .map(|v| v.to_string())
                                    .unwrap_or_else(|| key.cid.0.to_string()),
                            );
                            let filled = parse_dec(data.executed_qty.as_deref());
                            let time = data
                                .update_time
                                .and_then(DateTime::from_timestamp_millis)
                                .unwrap_or_else(Utc::now);
                            Ok(Open::new(order_id, time, filled))
                        }
                        Err(e) => Err(socket_order_err(e)),
                    },
                    Err(e) => Err(socket_order_err(e)),
                },
                Err(e) => Err(socket_order_err(e)),
            }
        };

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
        let wanted: Vec<String> = assets.iter().map(|a| a.as_ref().to_uppercase()).collect();
        if let Ok(ws) = self.get_ws().await {
            if let Ok(resp) = ws
                .futures_account_balance_v2(WsFuturesAccountBalanceV2Params::default())
                .await
            {
                if let Ok(data) = resp.data() {
                    let now = Utc::now();
                    let mut out = Vec::new();
                    for b in data {
                        let Some(asset_name) = b.asset else { continue };
                        let upper = asset_name.to_uppercase();
                        if !wanted.is_empty() && !wanted.contains(&upper) {
                            continue;
                        }
                        let total = parse_dec(b.balance.as_deref());
                        let free = b
                            .available_balance
                            .as_deref()
                            .and_then(|s| s.parse::<Decimal>().ok())
                            .unwrap_or(total);
                        out.push(AssetBalance::new(
                            AssetNameExchange::new(asset_name.to_lowercase()),
                            Balance::new(total, free),
                            now,
                        ));
                    }
                    return Ok(out);
                }
            }
            warn!("Futures WS futures_account_balance_v2 failed, falling back to REST");
        }
        self.fetch_balances_rest(&wanted).await
    }

    async fn fetch_open_orders(
        &self,
        instruments: &[InstrumentNameExchange],
    ) -> Result<Vec<Order<ExchangeId, InstrumentNameExchange, Open>>, UnindexedClientError> {
        let resp = self
            .rest
            .current_all_open_orders(CurrentAllOpenOrdersParams::default())
            .await
            .map_err(|e| UnindexedClientError::AccountSnapshot(e.to_string()))?;
        let data = resp
            .data()
            .await
            .map_err(|e| UnindexedClientError::AccountSnapshot(e.to_string()))?;

        let wanted: Vec<String> = instruments
            .iter()
            .map(|i| i.name().to_uppercase())
            .collect();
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
        let mut out = Vec::new();
        let start_ms = time_since.timestamp_millis();

        for sym in &self.config.symbols {
            let params = AccountTradeListParams::builder(sym.to_uppercase())
                .start_time(start_ms)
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

            for t in items {
                let price = parse_dec(t.price.as_deref());
                let quantity = parse_dec(t.qty.as_deref());
                if price <= Decimal::ZERO || quantity <= Decimal::ZERO {
                    continue;
                }
                let time_exchange = t
                    .time
                    .and_then(DateTime::from_timestamp_millis)
                    .unwrap_or_else(Utc::now);
                let side = if t.buyer == Some(true) || t.side.as_deref() == Some("BUY") {
                    Side::Buy
                } else {
                    Side::Sell
                };
                out.push(Trade {
                    id: TradeId::new(t.id.map(|v| v.to_string()).unwrap_or_default()),
                    order_id: OrderId::new(t.order_id.map(|v| v.to_string()).unwrap_or_default()),
                    instrument: InstrumentNameExchange::new(t.symbol.unwrap_or_else(|| sym.clone())),
                    strategy: StrategyId::new("unknown"),
                    time_exchange,
                    side,
                    price,
                    quantity,
                    fees: AssetFees::quote_fees(parse_dec(t.commission.as_deref())),
                });
            }
        }

        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use binance_sdk::derivatives_trading_usds_futures::websocket_streams::OrderTradeUpdateO;
    use rust_decimal_macros::dec;

    #[test]
    fn test_parse_futures_order_trade_update() {
        let mut upd = OrderTradeUpdate::default();
        let mut inner = OrderTradeUpdateO::default();
        inner.x = Some("NEW".into());
        inner.s = Some("BTCUSDT".into());
        upd.o = Some(Box::new(inner.clone()));
        assert!(parse_futures_order_trade_update(&upd).is_none());

        inner.x = Some("TRADE".into());
        inner.s_uppercase = Some("BUY".into());
        inner.i = Some(3001);
        inner.t = Some(4002);
        inner.l = Some("0.002".into());
        inner.l_uppercase = Some("61500.0".into());
        inner.n = Some("0.05".into());
        inner.t_uppercase = Some(1_700_000_000_000);
        upd.o = Some(Box::new(inner));

        let trade = parse_futures_order_trade_update(&upd).expect("should parse TRADE");
        assert_eq!(trade.id, TradeId::new("4002"));
        assert_eq!(trade.order_id, OrderId::new("3001"));
        assert_eq!(trade.instrument, InstrumentNameExchange::new("BTCUSDT"));
        assert_eq!(trade.side, Side::Buy);
        assert_eq!(trade.price, dec!(61500.0));
        assert_eq!(trade.quantity, dec!(0.002));
        assert_eq!(trade.fees.fees, dec!(0.05));
    }
}
