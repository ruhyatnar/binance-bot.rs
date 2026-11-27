pub mod dca;
pub mod grid;
pub mod trend;

use crate::config::{MarketKind, PairEntry, StrategyParamsConfig};
use crate::market_data::BotInstrumentData;
use crate::scanner::SymbolFilter;
use barter::engine::Engine;
use barter::engine::state::EngineState;
use barter::engine::state::global::DefaultGlobalData;
use barter::engine::state::instrument::InstrumentState;
use barter::engine::state::instrument::filter::InstrumentFilter;
use barter::strategy::algo::AlgoStrategy;
use barter::strategy::close_positions::{
    ClosePositionsStrategy, close_open_positions_with_market_orders,
};
use barter::strategy::on_disconnect::OnDisconnectStrategy;
use barter::strategy::on_trading_disabled::OnTradingDisabled;
use barter_execution::order::OrderKind;
use barter_execution::order::id::StrategyId;
use barter_execution::order::request::{OrderRequestCancel, OrderRequestOpen};
use barter_instrument::Side;
use barter_instrument::asset::AssetIndex;
use barter_instrument::exchange::{ExchangeId, ExchangeIndex};
use barter_instrument::instrument::InstrumentIndex;
use barter_instrument::instrument::kind::InstrumentKind;
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::sync::{Arc, Mutex};
use tracing::warn;

#[derive(Debug, Clone)]
pub struct SignalOrder {
    pub side: Side,
    pub price: Decimal,
    pub quantity: Decimal,
    pub kind: OrderKind,
    pub strategy_id: StrategyId,
    pub reduce_only: bool,
}

pub trait BotStrategy: Send + Sync + Debug {
    fn id(&self) -> StrategyId;
    fn evaluate(&self, instrument: &InstrumentState<BotInstrumentData>) -> Vec<SignalOrder>;
    fn cancel_orders(
        &self,
        _instrument: &InstrumentState<BotInstrumentData>,
    ) -> Vec<OrderRequestCancel<ExchangeIndex, InstrumentIndex>> {
        Vec::new()
    }
}

#[derive(Debug)]
pub struct StrategyRouter {
    pub id: StrategyId,
    strategies: HashMap<String, Box<dyn BotStrategy>>,
    pair_assignments: HashMap<(String, MarketKind), Vec<String>>,
    symbol_filters: HashMap<(String, MarketKind), SymbolFilter>,
    live_open_positions: Arc<Mutex<HashSet<(String, MarketKind)>>>,
}

fn market_from_kind<T>(kind: &InstrumentKind<T>) -> MarketKind {
    match kind {
        InstrumentKind::Perpetual(_) => MarketKind::Futures,
        _ => MarketKind::Spot,
    }
}

impl StrategyRouter {
    pub fn new(
        universe: &[PairEntry],
        order_notional_usdt: Decimal,
        symbol_filters: HashMap<(String, MarketKind), SymbolFilter>,
    ) -> Self {
        Self::with_params(
            universe,
            order_notional_usdt,
            symbol_filters,
            &StrategyParamsConfig::default(),
        )
    }

    pub fn with_params(
        universe: &[PairEntry],
        order_notional_usdt: Decimal,
        symbol_filters: HashMap<(String, MarketKind), SymbolFilter>,
        params: &StrategyParamsConfig,
    ) -> Self {
        let mut strategies: HashMap<String, Box<dyn BotStrategy>> = HashMap::new();
        strategies.insert(
            "trend_momentum".into(),
            Box::new(trend::TrendMomentumStrategy::new(
                params.trend_fast_ema,
                params.trend_slow_ema,
                params.trend_rsi_period,
                order_notional_usdt,
            )),
        );
        strategies.insert(
            "grid".into(),
            Box::new(grid::GridStrategy::new(
                params.grid_spacing_pct,
                params.grid_levels,
                order_notional_usdt,
            )),
        );
        let mut dca = dca::SmartDcaStrategy::new(
            params.dca_step_pct,
            params.dca_take_profit_pct,
            order_notional_usdt,
        );
        dca.cooldown_secs = params.dca_cooldown_secs;
        dca.max_steps = params.dca_max_steps;
        strategies.insert("smart_dca".into(), Box::new(dca));

        let mut pair_assignments = HashMap::new();
        for entry in universe {
            pair_assignments.insert(
                (entry.symbol.to_uppercase(), entry.market),
                entry.strategies.clone(),
            );
        }

        Self {
            id: StrategyId::new("router"),
            strategies,
            pair_assignments,
            symbol_filters,
            live_open_positions: Arc::new(Mutex::new(HashSet::new())),
        }
    }

    pub fn live_open_positions(&self) -> Arc<Mutex<HashSet<(String, MarketKind)>>> {
        Arc::clone(&self.live_open_positions)
    }

    pub fn evaluate_instrument(
        &self,
        instrument: &InstrumentState<BotInstrumentData>,
    ) -> Vec<SignalOrder> {
        let sym = instrument.instrument.name_exchange.name().to_uppercase();
        let market = market_from_kind(&instrument.instrument.kind);
        let key = (sym, market);
        let Some(assigned) = self.pair_assignments.get(&key) else {
            return Vec::new();
        };

        let Some(f) = self.symbol_filters.get(&key).copied() else {
            warn!(symbol = %key.0, market = ?key.1, "missing SymbolFilter; skipping order generation");
            return Vec::new();
        };
        let mut signals = Vec::new();
        for name in assigned {
            if let Some(strat) = self.strategies.get(name) {
                for mut sig in strat.evaluate(instrument) {
                    sig.price = f.round_price(sig.price);
                    sig.quantity = f.floor_qty(sig.quantity);
                    if sig.quantity <= Decimal::ZERO
                        || sig.price <= Decimal::ZERO
                        || sig.price * sig.quantity < f.min_notional
                    {
                        continue;
                    }
                    signals.push(sig);
                }
            }
        }
        signals
    }
}

impl AlgoStrategy for StrategyRouter {
    type State = EngineState<DefaultGlobalData, BotInstrumentData>;

    fn generate_algo_orders(
        &self,
        state: &Self::State,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>>,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>>,
    ) {
        let mut cancels = Vec::new();
        let mut opens = Vec::new();
        let mut open_set = HashSet::new();
        for instrument in state.instruments.instruments(&InstrumentFilter::None) {
            let sym = instrument.instrument.name_exchange.name().to_uppercase();
            let market = market_from_kind(&instrument.instrument.kind);
            if instrument.position.current.is_some() {
                open_set.insert((sym.clone(), market));
            }
            if let Some(assigned) = self.pair_assignments.get(&(sym, market)) {
                for name in assigned {
                    if let Some(strat) = self.strategies.get(name) {
                        cancels.extend(strat.cancel_orders(instrument));
                    }
                }
            }
            for sig in self.evaluate_instrument(instrument) {
                let tif = match sig.kind {
                    OrderKind::Market => barter_execution::order::TimeInForce::ImmediateOrCancel,
                    OrderKind::Limit => barter_execution::order::TimeInForce::GoodUntilCancelled {
                        post_only: false,
                    },
                };
                opens.push(OrderRequestOpen::new(
                    barter_execution::order::OrderKey::new(
                        instrument.instrument.exchange,
                        instrument.key,
                        sig.strategy_id.clone(),
                        crate::execution::tagged_client_order_id_for_order(
                            &sig.strategy_id,
                            sig.reduce_only,
                        ),
                    ),
                    barter_execution::order::request::RequestOpen::new(
                        sig.side,
                        sig.price,
                        sig.quantity,
                        sig.kind,
                        tif,
                    ),
                ));
            }
        }
        *self.live_open_positions.lock().unwrap() = open_set;
        (cancels, opens)
    }
}

impl ClosePositionsStrategy for StrategyRouter {
    type State = EngineState<DefaultGlobalData, BotInstrumentData>;

    fn close_positions_requests<'a>(
        &'a self,
        state: &'a Self::State,
        filter: &'a InstrumentFilter,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>> + 'a,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>> + 'a,
    )
    where
        ExchangeIndex: 'a,
        AssetIndex: 'a,
        InstrumentIndex: 'a,
    {
        let (cancels, raw_opens) =
            close_open_positions_with_market_orders(&self.id, state, filter, |_| {
                crate::execution::tagged_client_order_id(&self.id)
            });
        let opens: Vec<_> = raw_opens
            .into_iter()
            .filter_map(|mut req| {
                let inst = state.instruments.instrument_index(&req.key.instrument);
                let key = (
                    inst.instrument.name_exchange.name().to_uppercase(),
                    market_from_kind(&inst.instrument.kind),
                );
                if let Some(f) = self.symbol_filters.get(&key) {
                    req.state.quantity = f.floor_qty(req.state.quantity);
                }
                (req.state.quantity > Decimal::ZERO).then_some(req)
            })
            .collect();
        (cancels, opens)
    }
}

impl<Clock, State, ExecutionTxs, Risk> OnDisconnectStrategy<Clock, State, ExecutionTxs, Risk>
    for StrategyRouter
{
    type OnDisconnect = ();

    fn on_disconnect(
        _: &mut Engine<Clock, State, ExecutionTxs, Self, Risk>,
        _: ExchangeId,
    ) -> Self::OnDisconnect {
    }
}

impl<Clock, State, ExecutionTxs, Risk> OnTradingDisabled<Clock, State, ExecutionTxs, Risk>
    for StrategyRouter
{
    type OnTradingDisabled = ();

    fn on_trading_disabled(_: &mut Engine<Clock, State, ExecutionTxs, Self, Risk>) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::MarketKind;
    use barter::engine::state::builder::EngineStateBuilder;
    use barter_instrument::{
        Underlying,
        asset::Asset,
        index::IndexedInstruments,
        instrument::{
            Instrument, kind::InstrumentKind, name::InstrumentNameExchange,
            name::InstrumentNameInternal, quote::InstrumentQuoteAsset,
        },
    };
    use chrono::Utc;
    use rust_decimal_macros::dec;

    fn default_filter() -> SymbolFilter {
        SymbolFilter {
            tick_size: dec!(0.01),
            step_size: dec!(0.0001),
            min_notional: dec!(5),
        }
    }

    #[test]
    fn test_router_dispatches_only_assigned_strategies_per_pair() {
        let universe = vec![PairEntry {
            symbol: "BTCUSDT".into(),
            market: MarketKind::Spot,
            strategies: vec!["grid".into()],
        }];
        let mut filters = HashMap::new();
        filters.insert(("BTCUSDT".into(), MarketKind::Spot), default_filter());
        let router = StrategyRouter::new(&universe, dec!(50), filters);

        let instruments = IndexedInstruments::new([Instrument::new(
            ExchangeId::BinanceSpot,
            InstrumentNameInternal::new("binance_spot_btc_usdt"),
            InstrumentNameExchange::new("BTCUSDT"),
            Underlying::new(Asset::new_from_exchange("btc"), Asset::new_from_exchange("usdt")),
            InstrumentQuoteAsset::UnderlyingQuote,
            InstrumentKind::Spot,
            None,
        )]);
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
            BotInstrumentData::new(60)
        })
        .build();

        let inst_mut = state
            .instruments
            .instrument_index_mut(&InstrumentIndex(0));
        inst_mut.data.candles.update(Utc::now(), dec!(50000), dec!(1));

        let signals = router.evaluate_instrument(state.instruments.instrument_index(&InstrumentIndex(0)));
        assert!(!signals.is_empty());
        assert!(signals.iter().all(|s| s.strategy_id == StrategyId::new("grid")));
    }

    #[test]
    fn test_router_separates_spot_and_futures_for_same_symbol() {
        use barter_instrument::instrument::kind::perpetual::PerpetualContract;

        let universe = vec![
            PairEntry {
                symbol: "BTCUSDT".into(),
                market: MarketKind::Spot,
                strategies: vec!["smart_dca".into()],
            },
            PairEntry {
                symbol: "BTCUSDT".into(),
                market: MarketKind::Futures,
                strategies: vec!["grid".into()],
            },
        ];
        let mut filters = HashMap::new();
        filters.insert(("BTCUSDT".into(), MarketKind::Spot), default_filter());
        filters.insert(("BTCUSDT".into(), MarketKind::Futures), default_filter());
        let router = StrategyRouter::new(&universe, dec!(50), filters);

        let usdt = Asset::new_from_exchange("usdt");
        let instruments = IndexedInstruments::new([
            Instrument::new(
                ExchangeId::BinanceSpot,
                InstrumentNameInternal::new("binance_spot_btc_usdt"),
                InstrumentNameExchange::new("BTCUSDT"),
                Underlying::new(Asset::new_from_exchange("btc"), usdt.clone()),
                InstrumentQuoteAsset::UnderlyingQuote,
                InstrumentKind::Spot,
                None,
            ),
            Instrument::new(
                ExchangeId::BinanceFuturesUsd,
                InstrumentNameInternal::new("binance_futures_usd_btc_usdt"),
                InstrumentNameExchange::new("BTCUSDT"),
                Underlying::new(Asset::new_from_exchange("btc"), usdt.clone()),
                InstrumentQuoteAsset::UnderlyingQuote,
                InstrumentKind::Perpetual(PerpetualContract {
                    contract_size: dec!(1),
                    settlement_asset: usdt,
                }),
                None,
            ),
        ]);
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
            BotInstrumentData::new(60)
        })
        .build();

        for idx in [0, 1] {
            state
                .instruments
                .instrument_index_mut(&InstrumentIndex(idx))
                .data
                .candles
                .update(Utc::now(), dec!(50000), dec!(1));
        }

        let mut spot_idx = None;
        let mut fut_idx = None;
        for inst in state.instruments.instruments(&InstrumentFilter::None) {
            match inst.instrument.kind {
                InstrumentKind::Perpetual(_) => fut_idx = Some(inst.key),
                _ => spot_idx = Some(inst.key),
            }
        }
        let spot_idx = spot_idx.unwrap();
        let fut_idx = fut_idx.unwrap();

        let spot_sigs = router.evaluate_instrument(state.instruments.instrument_index(&spot_idx));
        let fut_sigs = router.evaluate_instrument(state.instruments.instrument_index(&fut_idx));
        assert!(spot_sigs.iter().all(|s| s.strategy_id == StrategyId::new("smart_dca")));
        assert!(fut_sigs.iter().all(|s| s.strategy_id == StrategyId::new("grid")));
        assert!(!spot_sigs.is_empty());
        assert!(!fut_sigs.is_empty());
    }

    #[test]
    fn test_router_applies_symbol_filter_rounding_and_rejects_below_min_notional() {
        let universe = vec![PairEntry {
            symbol: "BTCUSDT".into(),
            market: MarketKind::Spot,
            strategies: vec!["smart_dca".into()],
        }];
        let mut filters = HashMap::new();
        filters.insert(
            ("BTCUSDT".into(), MarketKind::Spot),
            SymbolFilter {
                tick_size: dec!(0.1),
                step_size: dec!(0.01),
                min_notional: dec!(10),
            },
        );
        let router = StrategyRouter::new(&universe, dec!(15.19), filters);

        let instruments = IndexedInstruments::new([Instrument::new(
            ExchangeId::BinanceSpot,
            InstrumentNameInternal::new("binance_spot_btc_usdt"),
            InstrumentNameExchange::new("BTCUSDT"),
            Underlying::new(Asset::new_from_exchange("btc"), Asset::new_from_exchange("usdt")),
            InstrumentQuoteAsset::UnderlyingQuote,
            InstrumentKind::Spot,
            None,
        )]);
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
            BotInstrumentData::new(60)
        })
        .build();
        state
            .instruments
            .instrument_index_mut(&InstrumentIndex(0))
            .data
            .candles
            .update(Utc::now(), dec!(100.14), dec!(1));

        let signals = router.evaluate_instrument(state.instruments.instrument_index(&InstrumentIndex(0)));
        assert_eq!(signals.len(), 1);
        assert_eq!(signals[0].price, dec!(100.1));
        assert_eq!(signals[0].quantity, dec!(0.15));

        // Now set min_notional higher than 15.19 -> signal must be filtered out
        let mut high_min_filters = HashMap::new();
        high_min_filters.insert(
            ("BTCUSDT".into(), MarketKind::Spot),
            SymbolFilter {
                tick_size: dec!(0.1),
                step_size: dec!(0.01),
                min_notional: dec!(25),
            },
        );
        let strict_router = StrategyRouter::new(&universe, dec!(15.19), high_min_filters);
        assert!(
            strict_router
                .evaluate_instrument(state.instruments.instrument_index(&InstrumentIndex(0)))
                .is_empty()
        );

        // Missing SymbolFilter -> must skip rather than submitting unrounded orders
        let no_filter_router = StrategyRouter::new(&universe, dec!(15.19), HashMap::new());
        assert!(
            no_filter_router
                .evaluate_instrument(state.instruments.instrument_index(&InstrumentIndex(0)))
                .is_empty()
        );
    }

    #[test]
    fn test_router_tags_close_positions_and_dca_tp_orders_as_reduce_only() {
        use crate::execution::{is_close_client_order_id, strategy_id_from_cid};
        use barter_execution::order::id::OrderId;
        use barter_execution::trade::{AssetFees, Trade, TradeId};
        use barter_instrument::instrument::kind::perpetual::PerpetualContract;

        let universe = vec![PairEntry {
            symbol: "BTCUSDT".into(),
            market: MarketKind::Futures,
            strategies: vec!["smart_dca".into()],
        }];
        let mut filters = HashMap::new();
        filters.insert(("BTCUSDT".into(), MarketKind::Futures), default_filter());
        let router = StrategyRouter::new(&universe, dec!(50), filters);

        let usdt = Asset::new_from_exchange("usdt");
        let instruments = IndexedInstruments::new([Instrument::new(
            ExchangeId::BinanceFuturesUsd,
            InstrumentNameInternal::new("binance_futures_usd_btc_usdt"),
            InstrumentNameExchange::new("BTCUSDT"),
            Underlying::new(Asset::new_from_exchange("btc"), usdt.clone()),
            InstrumentQuoteAsset::UnderlyingQuote,
            InstrumentKind::Perpetual(PerpetualContract {
                contract_size: dec!(1),
                settlement_asset: usdt,
            }),
            None,
        )]);
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
            BotInstrumentData::new(60)
        })
        .build();
        let inst = state.instruments.instrument_index_mut(&InstrumentIndex(0));
        inst.position.update_from_trade(&Trade {
            id: TradeId::new("t1"),
            order_id: OrderId::new("o1"),
            instrument: InstrumentIndex(0),
            strategy: StrategyId::new("smart_dca"),
            time_exchange: Utc::now(),
            side: Side::Buy,
            price: dec!(100),
            quantity: dec!(1),
            fees: AssetFees::quote_fees(dec!(0)),
        });
        inst.data.candles.update(Utc::now(), dec!(105), dec!(1));

        let (_, opens) = router.generate_algo_orders(&state);
        let opens: Vec<_> = opens.into_iter().collect();
        assert_eq!(opens.len(), 1);
        assert!(is_close_client_order_id(&opens[0].key.cid.0));
        assert_eq!(strategy_id_from_cid(&opens[0].key.cid.0), StrategyId::new("smart_dca"));

        let (_, close_opens) = router.close_positions_requests(&state, &InstrumentFilter::None);
        let close_opens: Vec<_> = close_opens.into_iter().collect();
        assert_eq!(close_opens.len(), 1);
        assert!(is_close_client_order_id(&close_opens[0].key.cid.0));
        assert_eq!(strategy_id_from_cid(&close_opens[0].key.cid.0), StrategyId::new("router"));
    }
}
