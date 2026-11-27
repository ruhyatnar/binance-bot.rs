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

        let is_spot = matches!(
            instrument.instrument.kind,
            barter_instrument::instrument::kind::InstrumentKind::Spot
        );
        let spot_sell_qty = if is_spot {
            match &instrument.position.current {
                Some(pos) if pos.side == barter_instrument::Side::Buy && pos.quantity_abs > Decimal::ZERO => {
                    (pos.quantity_abs / Decimal::from(self.levels)).round_dp(6)
                }
                _ => Decimal::ZERO,
            }
        } else {
            Decimal::ZERO
        };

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
                let sell_qty = if is_spot {
                    spot_sell_qty
                } else {
                    (self.order_notional_usdt / sell_price).round_dp(6)
                };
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
    fn test_grid_emits_buy_only_on_flat_spot_and_both_sides_on_futures() {
        use barter_instrument::instrument::kind::perpetual::PerpetualContract;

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
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData::default(), |_| {
            BotInstrumentData::new(60)
        })
        .build();
        for idx in [0, 1] {
            state
                .instruments
                .instrument_index_mut(&InstrumentIndex(idx))
                .data
                .candles
                .update(Utc::now(), dec!(100), dec!(1));
        }

        let mut spot_idx = None;
        let mut fut_idx = None;
        for inst in state.instruments.instruments(&barter::engine::state::instrument::filter::InstrumentFilter::None) {
            match inst.instrument.kind {
                InstrumentKind::Perpetual(_) => fut_idx = Some(inst.key),
                _ => spot_idx = Some(inst.key),
            }
        }
        let spot_idx = spot_idx.unwrap();
        let fut_idx = fut_idx.unwrap();

        let strat = GridStrategy::new(dec!(0.01), 2, dec!(50));
        let spot_signals = strat.evaluate(state.instruments.instrument_index(&spot_idx));
        assert_eq!(spot_signals.len(), 2);
        assert!(spot_signals.iter().all(|s| s.side == Side::Buy));

        let fut_signals = strat.evaluate(state.instruments.instrument_index(&fut_idx));
        assert_eq!(fut_signals.len(), 4);
        assert_eq!(fut_signals.iter().filter(|s| s.side == Side::Buy).count(), 2);
        assert_eq!(fut_signals.iter().filter(|s| s.side == Side::Sell).count(), 2);
    }
}
