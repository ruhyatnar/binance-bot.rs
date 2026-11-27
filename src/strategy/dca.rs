use crate::market_data::BotInstrumentData;
use crate::strategy::{BotStrategy, SignalOrder};
use barter::engine::state::instrument::InstrumentState;
use barter_execution::order::id::StrategyId;
use rust_decimal::Decimal;

#[derive(Debug, Clone)]
pub struct SmartDcaStrategy {
    pub step_pct: Decimal,
    pub take_profit_pct: Decimal,
    pub order_notional_usdt: Decimal,
}

impl SmartDcaStrategy {
    pub fn new(step_pct: Decimal, take_profit_pct: Decimal, order_notional_usdt: Decimal) -> Self {
        Self {
            step_pct,
            take_profit_pct,
            order_notional_usdt,
        }
    }
}

impl BotStrategy for SmartDcaStrategy {
    fn id(&self) -> StrategyId {
        StrategyId::new("smart_dca")
    }

    fn evaluate(&self, instrument: &InstrumentState<BotInstrumentData>) -> Vec<SignalOrder> {
        let Some(price) = instrument.data.candles.last_price() else {
            return Vec::new();
        };
        if price <= Decimal::ZERO || instrument.orders.0.values().next().is_some() {
            return Vec::new();
        }

        match &instrument.position.current {
            None => {
                let qty = (self.order_notional_usdt / price).round_dp(6);
                if qty > Decimal::ZERO {
                    vec![SignalOrder {
                        side: barter_instrument::Side::Buy,
                        price,
                        quantity: qty,
                        kind: barter_execution::order::OrderKind::Market,
                        strategy_id: self.id(),
                    }]
                } else {
                    Vec::new()
                }
            }
            Some(pos) if pos.side == barter_instrument::Side::Buy => {
                let entry = pos.price_entry_average;
                if entry <= Decimal::ZERO {
                    return Vec::new();
                }
                let tp_price = entry * (Decimal::ONE + self.take_profit_pct);
                let dca_price = entry * (Decimal::ONE - self.step_pct);
                if price >= tp_price {
                    vec![SignalOrder {
                        side: barter_instrument::Side::Sell,
                        price,
                        quantity: pos.quantity_abs,
                        kind: barter_execution::order::OrderKind::Market,
                        strategy_id: self.id(),
                    }]
                } else if price <= dca_price {
                    let qty = (self.order_notional_usdt / price).round_dp(6);
                    if qty > Decimal::ZERO {
                        vec![SignalOrder {
                            side: barter_instrument::Side::Buy,
                            price,
                            quantity: qty,
                            kind: barter_execution::order::OrderKind::Market,
                            strategy_id: self.id(),
                        }]
                    } else {
                        Vec::new()
                    }
                } else {
                    Vec::new()
                }
            }
            Some(_) => Vec::new(),
        }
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
    fn test_smart_dca_buys_on_initial_entry_when_price_available() {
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

        let strat = SmartDcaStrategy::new(dec!(0.02), dec!(0.03), dec!(50));
        let signals = strat.evaluate(state.instruments.instrument_index(&InstrumentIndex(0)));
        assert_eq!(signals.len(), 1);
        assert_eq!(signals[0].side, Side::Buy);
    }

    #[test]
    fn test_smart_dca_uses_current_quantity_abs_for_take_profit_and_buys_on_dip() {
        use barter_execution::order::id::OrderId;
        use barter_execution::trade::{AssetFees, Trade, TradeId};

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
        let inst = state.instruments.instrument_index_mut(&InstrumentIndex(0));
        // Buy 2, sell 1 => quantity_abs=1, quantity_abs_max=2
        inst.position.update_from_trade(&Trade {
            id: TradeId::new("t1"),
            order_id: OrderId::new("o1"),
            instrument: InstrumentIndex(0),
            strategy: StrategyId::new("smart_dca"),
            time_exchange: Utc::now(),
            side: Side::Buy,
            price: dec!(100),
            quantity: dec!(2),
            fees: AssetFees::quote_fees(dec!(0)),
        });
        inst.position.update_from_trade(&Trade {
            id: TradeId::new("t2"),
            order_id: OrderId::new("o2"),
            instrument: InstrumentIndex(0),
            strategy: StrategyId::new("smart_dca"),
            time_exchange: Utc::now(),
            side: Side::Sell,
            price: dec!(101),
            quantity: dec!(1),
            fees: AssetFees::quote_fees(dec!(0)),
        });

        let strat = SmartDcaStrategy::new(dec!(0.02), dec!(0.03), dec!(50));
        // Dip below 98 => DCA buy
        inst.data.candles.update(Utc::now(), dec!(97), dec!(1));
        let dip = strat.evaluate(state.instruments.instrument_index(&InstrumentIndex(0)));
        assert_eq!(dip.len(), 1);
        assert_eq!(dip[0].side, Side::Buy);

        // Rally above 103 => TP sell with quantity_abs (1, not 2)
        state
            .instruments
            .instrument_index_mut(&InstrumentIndex(0))
            .data
            .candles
            .update(Utc::now() + chrono::Duration::seconds(60), dec!(104), dec!(1));
        let tp = strat.evaluate(state.instruments.instrument_index(&InstrumentIndex(0)));
        assert_eq!(tp.len(), 1);
        assert_eq!(tp[0].side, Side::Sell);
        assert_eq!(tp[0].quantity, dec!(1));
    }
}
