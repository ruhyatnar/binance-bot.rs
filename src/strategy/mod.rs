pub mod dca;
pub mod grid;
pub mod trend;

use crate::config::PairEntry;
use crate::market_data::BotInstrumentData;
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
use barter_execution::order::id::{ClientOrderId, StrategyId};
use barter_execution::order::request::{OrderRequestCancel, OrderRequestOpen};
use barter_instrument::Side;
use barter_instrument::asset::AssetIndex;
use barter_instrument::exchange::{ExchangeId, ExchangeIndex};
use barter_instrument::instrument::InstrumentIndex;
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::fmt::Debug;

#[derive(Debug, Clone)]
pub struct SignalOrder {
    pub side: Side,
    pub price: Decimal,
    pub quantity: Decimal,
    pub kind: OrderKind,
    pub strategy_id: StrategyId,
}

pub trait BotStrategy: Send + Sync + Debug {
    fn id(&self) -> StrategyId;
    fn evaluate(&self, instrument: &InstrumentState<BotInstrumentData>) -> Vec<SignalOrder>;
}

#[derive(Debug)]
pub struct StrategyRouter {
    pub id: StrategyId,
    strategies: HashMap<String, Box<dyn BotStrategy>>,
    pair_assignments: HashMap<String, Vec<String>>,
}

impl StrategyRouter {
    pub fn new(universe: &[PairEntry], order_notional_usdt: Decimal) -> Self {
        let mut strategies: HashMap<String, Box<dyn BotStrategy>> = HashMap::new();
        strategies.insert(
            "trend_momentum".into(),
            Box::new(trend::TrendMomentumStrategy::new(9, 21, 14, order_notional_usdt)),
        );
        strategies.insert(
            "grid".into(),
            Box::new(grid::GridStrategy::new(
                rust_decimal_macros::dec!(0.005),
                3,
                order_notional_usdt,
            )),
        );
        strategies.insert(
            "smart_dca".into(),
            Box::new(dca::SmartDcaStrategy::new(
                rust_decimal_macros::dec!(0.02),
                rust_decimal_macros::dec!(0.03),
                order_notional_usdt,
            )),
        );

        let mut pair_assignments = HashMap::new();
        for entry in universe {
            pair_assignments.insert(entry.symbol.to_uppercase(), entry.strategies.clone());
        }

        Self {
            id: StrategyId::new("router"),
            strategies,
            pair_assignments,
        }
    }

    pub fn evaluate_instrument(
        &self,
        instrument: &InstrumentState<BotInstrumentData>,
    ) -> Vec<SignalOrder> {
        let sym = instrument.instrument.name_exchange.name().to_uppercase();
        let Some(assigned) = self.pair_assignments.get(&sym) else {
            return Vec::new();
        };

        let mut signals = Vec::new();
        for name in assigned {
            if let Some(strat) = self.strategies.get(name) {
                signals.extend(strat.evaluate(instrument));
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
        let mut opens = Vec::new();
        for instrument in state.instruments.instruments(&InstrumentFilter::None) {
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
                        sig.strategy_id,
                        ClientOrderId::random(),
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
        (
            std::iter::empty::<OrderRequestCancel<ExchangeIndex, InstrumentIndex>>(),
            opens,
        )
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
        close_open_positions_with_market_orders(&self.id, state, filter, |_| {
            ClientOrderId::random()
        })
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

    #[test]
    fn test_router_dispatches_only_assigned_strategies_per_pair() {
        let universe = vec![PairEntry {
            symbol: "BTCUSDT".into(),
            market: MarketKind::Spot,
            strategies: vec!["grid".into()],
        }];
        let router = StrategyRouter::new(&universe, dec!(50));

        let instruments = IndexedInstruments::new([Instrument::new(
            ExchangeId::BinanceSpot,
            InstrumentNameInternal::new("binance_spot_btc_usdt"),
            InstrumentNameExchange::new("BTCUSDT"),
            Underlying::new(Asset::new_from_exchange("btc"), Asset::new_from_exchange("usdt")),
            InstrumentQuoteAsset::UnderlyingQuote,
            InstrumentKind::Spot,
            None,
        )]);
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData::default(), |_| {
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
}
