use crate::market_data::BotInstrumentData;
use crate::strategy::{BotStrategy, SignalOrder};
use barter::engine::state::instrument::InstrumentState;
use barter_execution::order::id::StrategyId;
use rust_decimal::Decimal;

#[derive(Debug, Clone)]
pub struct GridStrategy {
    pub grid_spacing_pct: Decimal,
    pub levels: usize,
    pub order_notional_usdt: Decimal,
}

impl GridStrategy {
    pub fn new(grid_spacing_pct: Decimal, levels: usize, order_notional_usdt: Decimal) -> Self {
        Self {
            grid_spacing_pct,
            levels,
            order_notional_usdt,
        }
    }
}

impl BotStrategy for GridStrategy {
    fn id(&self) -> StrategyId {
        StrategyId::new("grid")
    }

    fn evaluate(&self, instrument: &InstrumentState<BotInstrumentData>) -> Vec<SignalOrder> {
        let Some(price) = instrument.data.candles.last_price() else {
            return Vec::new();
        };
        if price <= Decimal::ZERO || self.levels == 0 {
            return Vec::new();
        }
        if instrument.orders.0.values().next().is_some() {
            return Vec::new();
        }

        let mut orders = Vec::with_capacity(self.levels * 2);
        for level in 1..=self.levels {
            let offset = self.grid_spacing_pct * Decimal::from(level);
            let buy_price = (price * (Decimal::ONE - offset)).round_dp(4);
            let sell_price = (price * (Decimal::ONE + offset)).round_dp(4);

            if buy_price > Decimal::ZERO {
                let buy_qty = (self.order_notional_usdt / buy_price).round_dp(6);
                if buy_qty > Decimal::ZERO {
                    orders.push(SignalOrder {
                        side: barter_instrument::Side::Buy,
                        price: buy_price,
                        quantity: buy_qty,
                        kind: barter_execution::order::OrderKind::Limit,
                        strategy_id: self.id(),
                    });
                }
            }
            if sell_price > Decimal::ZERO {
                let sell_qty = (self.order_notional_usdt / sell_price).round_dp(6);
                if sell_qty > Decimal::ZERO {
                    orders.push(SignalOrder {
                        side: barter_instrument::Side::Sell,
                        price: sell_price,
                        quantity: sell_qty,
                        kind: barter_execution::order::OrderKind::Limit,
                        strategy_id: self.id(),
                    });
                }
            }
        }
        orders
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use barter::engine::state::builder::EngineStateBuilder;
    use barter::engine::state::global::DefaultGlobalData;
    use barter_instrument::{
        Side, Underlying,
        asset::Asset,
        exchange::ExchangeId,
        index::IndexedInstruments,
        instrument::{
            Instrument, InstrumentIndex, kind::InstrumentKind, name::InstrumentNameExchange,
            name::InstrumentNameInternal, quote::InstrumentQuoteAsset,
        },
    };
    use chrono::Utc;
    use rust_decimal_macros::dec;

    #[test]
    fn test_grid_emits_buy_and_sell_levels_around_price() {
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
        state
            .instruments
            .instrument_index_mut(&InstrumentIndex(0))
            .data
            .candles
            .update(Utc::now(), dec!(100), dec!(1));

        let strat = GridStrategy::new(dec!(0.01), 2, dec!(50));
        let signals = strat.evaluate(state.instruments.instrument_index(&InstrumentIndex(0)));
        assert_eq!(signals.len(), 4);
        assert_eq!(signals.iter().filter(|s| s.side == Side::Buy).count(), 2);
        assert_eq!(signals.iter().filter(|s| s.side == Side::Sell).count(), 2);
    }
}
