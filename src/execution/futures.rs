use crate::execution::BinanceExecutionConfig;
use anyhow::Result;
use barter_execution::{
    AccountEvent, AccountEventKind, InstrumentAccountSnapshot, UnindexedAccountEvent,
    UnindexedAccountSnapshot,
    balance::{AssetBalance, Balance},
    client::ExecutionClient,
    error::{ConnectivityError, OrderError, UnindexedClientError, UnindexedOrderError},
    order::{
        Order, OrderKey, OrderKind, TimeInForce,
        id::{ClientOrderId, OrderId, StrategyId},
        request::{OrderRequestCancel, OrderRequestOpen, UnindexedOrderResponseCancel},
        state::{ActiveOrderState, Cancelled, Open, OrderState},
    },
    trade::Trade,
};
use barter_instrument::{
    Side,
    asset::{QuoteAsset, name::AssetNameExchange},
    exchange::ExchangeId,
    instrument::name::InstrumentNameExchange,
};
use binance_sdk::{
    config::ConfigurationRestApi,
    derivatives_trading_usds_futures::{
        DerivativesTradingUsdsFuturesRestApi,
        rest_api::{
            CancelOrderParams, ChangeInitialLeverageParams, ChangeMarginTypeMarginTypeEnum,
            ChangeMarginTypeParams, CurrentAllOpenOrdersParams,
            FuturesAccountBalanceV2Params, NewOrderParams, NewOrderSideEnum,
            NewOrderTimeInForceEnum, NewOrderTypeEnum, RestApi,
        },
    },
};
use chrono::{DateTime, Utc};
use futures::stream::BoxStream;
use rust_decimal::Decimal;
use std::{collections::HashMap, str::FromStr, time::Duration};
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tracing::{debug, warn};

#[derive(Clone)]
pub struct BinanceFuturesClient {
    config: BinanceExecutionConfig,
    rest: RestApi,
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
        let conf = ConfigurationRestApi::builder()
            .api_key(config.api_key.clone())
            .api_secret(config.api_secret.clone())
            .build()
            .expect("valid binance futures rest config");
        if config.testnet {
            DerivativesTradingUsdsFuturesRestApi::testnet(conf)
        } else {
            DerivativesTradingUsdsFuturesRestApi::production(conf)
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
}

impl ExecutionClient for BinanceFuturesClient {
    const EXCHANGE: ExchangeId = ExchangeId::BinanceFuturesUsd;

    type Config = BinanceExecutionConfig;
    type AccountStream = BoxStream<'static, UnindexedAccountEvent>;

    fn new(config: Self::Config) -> Self {
        let rest = Self::build_rest(&config);
        Self { config, rest }
    }

    async fn account_snapshot(
        &self,
        assets: &[AssetNameExchange],
        instruments: &[InstrumentNameExchange],
    ) -> Result<UnindexedAccountSnapshot, UnindexedClientError> {
        let balances = self.fetch_balances(assets).await?;
        let open_orders = self.fetch_open_orders(instruments).await?;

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

        Ok(UnindexedAccountSnapshot::new(
            Self::EXCHANGE,
            balances,
            snapshots,
        ))
    }

    async fn account_stream(
        &self,
        assets: &[AssetNameExchange],
        instruments: &[InstrumentNameExchange],
    ) -> Result<Self::AccountStream, UnindexedClientError> {
        let (tx, rx) = mpsc::unbounded_channel();
        let client = self.clone();
        let assets = assets.to_vec();
        let instruments = instruments.to_vec();

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(5));
            loop {
                interval.tick().await;
                if tx.is_closed() {
                    break;
                }
                match client.account_snapshot(&assets, &instruments).await {
                    Ok(snapshot) => {
                        let event =
                            AccountEvent::new(Self::EXCHANGE, AccountEventKind::Snapshot(snapshot));
                        if tx.send(event).is_err() {
                            break;
                        }
                    }
                    Err(err) => {
                        warn!(?err, "binance futures account_stream snapshot poll failed");
                    }
                }
            }
        });

        Ok(Box::pin(UnboundedReceiverStream::new(rx)))
    }

    async fn cancel_order(
        &self,
        request: OrderRequestCancel<ExchangeId, &InstrumentNameExchange>,
    ) -> Option<UnindexedOrderResponseCancel> {
        let symbol = request.key.instrument.name().to_uppercase();
        let mut builder = CancelOrderParams::builder(symbol);
        if let Some(id) = &request.state.id {
            if let Ok(order_id) = id.0.parse::<i64>() {
                builder = builder.order_id(order_id);
            }
        } else {
            builder = builder.orig_client_order_id(request.key.cid.0.to_string());
        }

        let key = OrderKey::new(
            request.key.exchange,
            request.key.instrument.clone(),
            request.key.strategy.clone(),
            request.key.cid.clone(),
        );

        let params = match builder.build() {
            Ok(p) => p,
            Err(e) => {
                return Some(UnindexedOrderResponseCancel::new(
                    key,
                    Err(OrderError::Connectivity(ConnectivityError::Socket(
                        e.to_string(),
                    ))),
                ));
            }
        };

        match self.rest.cancel_order(params).await {
            Ok(resp) => match resp.data().await {
                Ok(data) => {
                    let order_id = OrderId::new(
                        data.order_id
                            .map(|v| v.to_string())
                            .unwrap_or_else(|| request.key.cid.0.to_string()),
                    );
                    Some(UnindexedOrderResponseCancel::new(
                        key,
                        Ok(Cancelled::new(order_id, Utc::now())),
                    ))
                }
                Err(e) => Some(UnindexedOrderResponseCancel::new(
                    key,
                    Err(OrderError::Connectivity(ConnectivityError::Socket(
                        e.to_string(),
                    ))),
                )),
            },
            Err(e) => Some(UnindexedOrderResponseCancel::new(
                key,
                Err(OrderError::Connectivity(ConnectivityError::Socket(
                    e.to_string(),
                ))),
            )),
        }
    }

    async fn open_order(
        &self,
        request: OrderRequestOpen<ExchangeId, &InstrumentNameExchange>,
    ) -> Option<Order<ExchangeId, InstrumentNameExchange, Result<Open, UnindexedOrderError>>>
    {
        let symbol = request.key.instrument.name().to_uppercase();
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

        let key = OrderKey::new(
            request.key.exchange,
            request.key.instrument.clone(),
            request.key.strategy.clone(),
            request.key.cid.clone(),
        );

        let params = match builder.build() {
            Ok(p) => p,
            Err(e) => {
                return Some(Order::new(
                    key,
                    request.state.side,
                    request.state.price,
                    request.state.quantity,
                    request.state.kind,
                    request.state.time_in_force,
                    Err(OrderError::Connectivity(ConnectivityError::Socket(
                        e.to_string(),
                    ))),
                ));
            }
        };

        let state = match self.rest.new_order(params).await {
            Ok(resp) => match resp.data().await {
                Ok(data) => {
                    let order_id = OrderId::new(
                        data.order_id
                            .map(|v| v.to_string())
                            .unwrap_or_else(|| request.key.cid.0.to_string()),
                    );
                    let filled = data
                        .executed_qty
                        .as_deref()
                        .and_then(|s| Decimal::from_str(s).ok())
                        .unwrap_or(Decimal::ZERO);
                    let time = data
                        .update_time
                        .and_then(DateTime::from_timestamp_millis)
                        .unwrap_or_else(Utc::now);
                    Ok(Open::new(order_id, time, filled))
                }
                Err(e) => Err(OrderError::Connectivity(ConnectivityError::Socket(
                    e.to_string(),
                ))),
            },
            Err(e) => Err(OrderError::Connectivity(ConnectivityError::Socket(
                e.to_string(),
            ))),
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
        let wanted: Vec<String> = assets.iter().map(|a| a.as_ref().to_uppercase()).collect();
        let mut out = Vec::new();
        for b in data {
            let Some(asset_name) = b.asset else { continue };
            let upper = asset_name.to_uppercase();
            if !wanted.is_empty() && !wanted.contains(&upper) {
                continue;
            }
            let total = b
                .balance
                .as_deref()
                .and_then(|s| Decimal::from_str(s).ok())
                .unwrap_or(Decimal::ZERO);
            let free = b
                .available_balance
                .as_deref()
                .and_then(|s| Decimal::from_str(s).ok())
                .unwrap_or(total);
            out.push(AssetBalance::new(
                AssetNameExchange::new(asset_name.to_lowercase()),
                Balance::new(total, free),
                now,
            ));
        }
        Ok(out)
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
            let side = match o.side.as_deref() {
                Some("SELL") => Side::Sell,
                _ => Side::Buy,
            };
            let kind = match o.r#type.as_deref() {
                Some("LIMIT") => OrderKind::Limit,
                _ => OrderKind::Market,
            };
            let price = o
                .price
                .as_deref()
                .and_then(|s| Decimal::from_str(s).ok())
                .unwrap_or(Decimal::ZERO);
            let quantity = o
                .orig_qty
                .as_deref()
                .and_then(|s| Decimal::from_str(s).ok())
                .unwrap_or(Decimal::ZERO);
            let filled = o
                .executed_qty
                .as_deref()
                .and_then(|s| Decimal::from_str(s).ok())
                .unwrap_or(Decimal::ZERO);
            let time = o
                .time
                .and_then(DateTime::from_timestamp_millis)
                .unwrap_or_else(Utc::now);
            let cid = o
                .client_order_id
                .map(ClientOrderId::new)
                .unwrap_or_else(ClientOrderId::random);
            let oid = OrderId::new(o.order_id.map(|id| id.to_string()).unwrap_or_default());

            out.push(Order::new(
                OrderKey::new(
                    Self::EXCHANGE,
                    InstrumentNameExchange::new(sym),
                    StrategyId::new("unknown"),
                    cid,
                ),
                side,
                price,
                quantity,
                kind,
                TimeInForce::GoodUntilCancelled { post_only: false },
                Open::new(oid, time, filled),
            ));
        }

        Ok(out)
    }

    async fn fetch_trades(
        &self,
        _time_since: DateTime<Utc>,
    ) -> Result<Vec<Trade<QuoteAsset, InstrumentNameExchange>>, UnindexedClientError> {
        Ok(Vec::new())
    }
}
