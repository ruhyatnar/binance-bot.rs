use crate::market_data::BotInstrumentData;
use crate::strategy::{BotStrategy, SignalOrder};
use barter::engine::state::instrument::InstrumentState;
use barter_execution::order::id::StrategyId;
use barter_instrument::instrument::InstrumentIndex;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::sync::Mutex;

#[derive(Debug)]
pub struct SmartDcaStrategy {
    pub step_pct: Decimal,
    pub take_profit_pct: Decimal,
    pub order_notional_usdt: Decimal,
    pub cooldown_secs: i64,
    pub max_steps: usize,
    dca_state: Mutex<HashMap<InstrumentIndex, (Decimal, DateTime<Utc>, usize)>>,
}

impl Clone for SmartDcaStrategy {
    fn clone(&self) -> Self {
        Self {
            step_pct: self.step_pct,
            take_profit_pct: self.take_profit_pct,
            order_notional_usdt: self.order_notional_usdt,
            cooldown_secs: self.cooldown_secs,
            max_steps: self.max_steps,
            dca_state: Mutex::new(self.dca_state.lock().unwrap().clone()),
        }
    }
}

impl SmartDcaStrategy {
    pub fn new(step_pct: Decimal, take_profit_pct: Decimal, order_notional_usdt: Decimal) -> Self {
        Self {
            step_pct,
            take_profit_pct,
            order_notional_usdt,
            cooldown_secs: 60,
            max_steps: 5,
            dca_state: Mutex::new(HashMap::new()),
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
        let my_id = self.id();
        if price <= Decimal::ZERO
            || instrument.orders.0.values().any(|o| o.key.strategy == my_id)
        {
            return Vec::new();
        }

        match &instrument.position.current {
            None => {
                self.dca_state.lock().unwrap().remove(&instrument.key);
                let qty = self.order_notional_usdt / price;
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
                if price >= tp_price {
                    self.dca_state.lock().unwrap().remove(&instrument.key);
                    return vec![SignalOrder {
                        side: barter_instrument::Side::Sell,
                        price,
                        quantity: pos.quantity_abs,
                        kind: barter_execution::order::OrderKind::Market,
                        strategy_id: self.id(),
                    }];
                }

                let now = instrument
                    .data
                    .candles
                    .candles()
                    .back()
                    .map(|c| c.open_time)
                    .unwrap_or_else(Utc::now);
                let mut guard = self.dca_state.lock().unwrap();
                let (anchor_price, last_time, steps) = guard
                    .get(&instrument.key)
                    .copied()
                    .unwrap_or((entry, DateTime::<Utc>::UNIX_EPOCH, 0));

                if steps >= self.max_steps {
                    return Vec::new();
                }
                if (now - last_time).num_seconds() < self.cooldown_secs {
                    return Vec::new();
                }
                let dca_price = anchor_price * (Decimal::ONE - self.step_pct);
                if price <= dca_price {
                    let qty = self.order_notional_usdt / price;
                    if qty > Decimal::ZERO {
                        guard.insert(instrument.key, (price, now, steps + 1));
                        return vec![SignalOrder {
                            side: barter_instrument::Side::Buy,
                            price,
                            quantity: qty,
                            kind: barter_execution::order::OrderKind::Market,
                            strategy_id: self.id(),
                        }];
                    }
                }
                Vec::new()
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

    #[test]
    fn test_smart_dca_enforces_cooldown_last_price_and_max_steps() {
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
        let t0 = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let inst = state.instruments.instrument_index_mut(&InstrumentIndex(0));
        inst.position.update_from_trade(&Trade {
            id: TradeId::new("t1"),
            order_id: OrderId::new("o1"),
            instrument: InstrumentIndex(0),
            strategy: StrategyId::new("smart_dca"),
            time_exchange: t0,
            side: Side::Buy,
            price: dec!(100),
            quantity: dec!(1),
            fees: AssetFees::quote_fees(dec!(0)),
        });

        let mut strat = SmartDcaStrategy::new(dec!(0.02), dec!(0.03), dec!(50));
        strat.max_steps = 2;
        inst.data.candles.update(t0, dec!(97), dec!(1));
        assert_eq!(strat.evaluate(state.instruments.instrument_index(&InstrumentIndex(0))).len(), 1);

        // Same candle / within cooldown_secs (60s) -> must NOT fire again
        state
            .instruments
            .instrument_index_mut(&InstrumentIndex(0))
            .data
            .candles
            .update(t0 + chrono::Duration::seconds(10), dec!(94), dec!(1));
        assert!(strat.evaluate(state.instruments.instrument_index(&InstrumentIndex(0))).is_empty());

        // After cooldown AND another 2% drop below 97 -> fires step 2
        state
            .instruments
            .instrument_index_mut(&InstrumentIndex(0))
            .data
            .candles
            .update(t0 + chrono::Duration::seconds(60), dec!(94), dec!(1));
        assert_eq!(strat.evaluate(state.instruments.instrument_index(&InstrumentIndex(0))).len(), 1);

        // After max_steps=2 reached -> must NOT fire step 3 even after cooldown & deeper drop
        state
            .instruments
            .instrument_index_mut(&InstrumentIndex(0))
            .data
            .candles
            .update(t0 + chrono::Duration::seconds(120), dec!(90), dec!(1));
        assert!(strat.evaluate(state.instruments.instrument_index(&InstrumentIndex(0))).is_empty());
    }
}
