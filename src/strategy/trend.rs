use crate::market_data::BotInstrumentData;
use crate::strategy::{BotStrategy, SignalOrder};
use barter::engine::state::instrument::InstrumentState;
use barter_execution::order::id::StrategyId;
use rust_decimal::Decimal;

#[derive(Debug, Clone)]
pub struct TrendMomentumStrategy {
    pub fast_period: usize,
    pub slow_period: usize,
    pub rsi_period: usize,
    pub order_notional_usdt: Decimal,
}

impl TrendMomentumStrategy {
    pub fn new(
        fast_period: usize,
        slow_period: usize,
        rsi_period: usize,
        order_notional_usdt: Decimal,
    ) -> Self {
        Self {
            fast_period,
            slow_period,
            rsi_period,
            order_notional_usdt,
        }
    }
}

impl BotStrategy for TrendMomentumStrategy {
    fn id(&self) -> StrategyId {
        StrategyId::new("trend_momentum")
    }

    fn evaluate(&self, instrument: &InstrumentState<BotInstrumentData>) -> Vec<SignalOrder> {
        let Some(price) = instrument.data.candles.last_price() else {
            return Vec::new();
        };
        if price <= Decimal::ZERO {
            return Vec::new();
        }
        let Some(fast_ema) = instrument.data.candles.ema(self.fast_period) else {
            return Vec::new();
        };
        let Some(slow_ema) = instrument.data.candles.ema(self.slow_period) else {
            return Vec::new();
        };
        let Some(rsi) = instrument.data.candles.rsi(self.rsi_period) else {
            return Vec::new();
        };

        // Avoid spamming if this strategy already has active orders
        let my_id = self.id();
        if instrument.orders.0.values().any(|o| o.key.strategy == my_id) {
            return Vec::new();
        }

        let qty = self.order_notional_usdt / price;
        if qty <= Decimal::ZERO {
            return Vec::new();
        }

        let is_spot = matches!(
            instrument.instrument.kind,
            barter_instrument::instrument::kind::InstrumentKind::Spot
        );
        let pos_side = instrument.position.current.as_ref().map(|p| p.side);
        if fast_ema > slow_ema && rsi < Decimal::from(75) && pos_side != Some(barter_instrument::Side::Buy) {
            return vec![SignalOrder {
                side: barter_instrument::Side::Buy,
                price,
                quantity: qty,
                kind: barter_execution::order::OrderKind::Market,
                strategy_id: self.id(),
                reduce_only: false,
            }];
        }
        if fast_ema < slow_ema && rsi > Decimal::from(25) && pos_side != Some(barter_instrument::Side::Sell) {
            let sell_qty = if is_spot {
                match &instrument.position.current {
                    Some(pos) if pos.side == barter_instrument::Side::Buy && pos.quantity_abs > Decimal::ZERO => {
                        pos.quantity_abs
                    }
                    _ => return Vec::new(),
                }
            } else {
                qty
            };
            return vec![SignalOrder {
                side: barter_instrument::Side::Sell,
                price,
                quantity: sell_qty,
                kind: barter_execution::order::OrderKind::Market,
                strategy_id: self.id(),
                reduce_only: is_spot,
            }];
        }

        Vec::new()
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
    use chrono::{TimeZone, Utc};
    use rust_decimal_macros::dec;

    fn test_instruments() -> IndexedInstruments {
        IndexedInstruments::new([Instrument::new(
            ExchangeId::BinanceSpot,
            InstrumentNameInternal::new("binance_spot_btc_usdt"),
            InstrumentNameExchange::new("BTCUSDT"),
            Underlying::new(Asset::new_from_exchange("btc"), Asset::new_from_exchange("usdt")),
            InstrumentQuoteAsset::UnderlyingQuote,
            InstrumentKind::Spot,
            None,
        )])
    }

    #[test]
    fn test_trend_momentum_empty_candles_returns_no_orders() {
        let instruments = test_instruments();
        let state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
            BotInstrumentData::new(60)
        })
        .build();
        let strat = TrendMomentumStrategy::new(9, 21, 14, dec!(50));
        let signals = strat.evaluate(state.instruments.instrument_index(&InstrumentIndex(0)));
        assert!(signals.is_empty());
    }

    #[test]
    fn test_trend_momentum_bullish_crossover_emits_buy() {
        let instruments = test_instruments();
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
            BotInstrumentData::new(60)
        })
        .build();
        let inst = state.instruments.instrument_index_mut(&InstrumentIndex(0));
        let base = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        // Flat/declining then sharp uptrend so EMA(9) > EMA(21) and RSI < 70 or moderate
        for i in 0..25 {
            let price = if i < 18 {
                dec!(100) - Decimal::from(i)
            } else {
                dec!(85) + Decimal::from((i - 17) * 2)
            };
            inst.data
                .candles
                .update(base + chrono::Duration::seconds(i * 60), price, dec!(10));
        }
        let strat = TrendMomentumStrategy::new(9, 21, 14, dec!(50));
        let signals = strat.evaluate(state.instruments.instrument_index(&InstrumentIndex(0)));
        assert_eq!(signals.len(), 1);
        assert_eq!(signals[0].side, Side::Buy);
    }

    #[test]
    fn test_trend_momentum_does_not_short_sell_on_spot_without_position() {
        let instruments = test_instruments();
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
            BotInstrumentData::new(60)
        })
        .build();
        let inst = state.instruments.instrument_index_mut(&InstrumentIndex(0));
        let base = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        // Rising then falling so EMA(9) < EMA(21) with RSI > 25
        for i in 0..25 {
            let price = if i < 18 {
                dec!(100) + Decimal::from(i)
            } else {
                dec!(115) - Decimal::from((i - 17) * 2)
            };
            inst.data
                .candles
                .update(base + chrono::Duration::seconds(i * 60), price, dec!(10));
        }
        let strat = TrendMomentumStrategy::new(9, 21, 14, dec!(50));
        let signals = strat.evaluate(state.instruments.instrument_index(&InstrumentIndex(0)));
        assert!(signals.is_empty());
    }
}
