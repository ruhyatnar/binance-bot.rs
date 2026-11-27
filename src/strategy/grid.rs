use crate::market_data::BotInstrumentData;
use crate::strategy::{BotStrategy, SignalOrder};
use barter::engine::state::instrument::InstrumentState;
use barter_execution::order::id::StrategyId;
use barter_execution::order::request::{OrderRequestCancel, RequestCancel};
use barter_execution::order::state::ActiveOrderState;
use barter_instrument::{
    Side,
    exchange::ExchangeIndex,
    instrument::InstrumentIndex,
};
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

        let my_id = self.id();
        let mut active_buy_prices = Vec::new();
        let mut active_sell_prices = Vec::new();
        let mut active_sell_qty = Decimal::ZERO;
        for ord in instrument.orders.0.values().filter(|o| o.key.strategy == my_id) {
            match ord.side {
                Side::Buy => active_buy_prices.push(ord.price),
                Side::Sell => {
                    active_sell_prices.push(ord.price);
                    let rem = match &ord.state {
                        ActiveOrderState::Open(open) => {
                            open.quantity_remaining(ord.quantity).max(Decimal::ZERO)
                        }
                        ActiveOrderState::OpenInFlight(_) => ord.quantity,
                        ActiveOrderState::CancelInFlight(cancel) => cancel
                            .order
                            .as_ref()
                            .map(|open| open.quantity_remaining(ord.quantity).max(Decimal::ZERO))
                            .unwrap_or(ord.quantity),
                    };
                    active_sell_qty += rem;
                }
            }
        }

        let is_spot = matches!(
            instrument.instrument.kind,
            barter_instrument::instrument::kind::InstrumentKind::Spot
        );
        let mut remaining_spot_sell = if is_spot {
            match &instrument.position.current {
                Some(pos) if pos.side == Side::Buy && pos.quantity_abs > active_sell_qty => {
                    pos.quantity_abs - active_sell_qty
                }
                _ => Decimal::ZERO,
            }
        } else {
            Decimal::ZERO
        };

        let tol = self.grid_spacing_pct / Decimal::TWO;
        let has_order_near = |prices: &[Decimal], target: Decimal| -> bool {
            prices
                .iter()
                .any(|p| (*p - target).abs() <= target * tol)
        };

        let mut orders = Vec::with_capacity(self.levels * 2);
        let mut emitted_buys = 0usize;
        let mut emitted_sells = 0usize;
        for level in 1..=self.levels {
            let offset = self.grid_spacing_pct * Decimal::from(level);
            let buy_price = price * (Decimal::ONE - offset);
            let sell_price = price * (Decimal::ONE + offset);

            if buy_price > Decimal::ZERO
                && active_buy_prices.len() + emitted_buys < self.levels
                && !has_order_near(&active_buy_prices, buy_price)
            {
                let buy_qty = self.order_notional_usdt / buy_price;
                if buy_qty > Decimal::ZERO {
                    orders.push(SignalOrder {
                        side: Side::Buy,
                        price: buy_price,
                        quantity: buy_qty,
                        kind: barter_execution::order::OrderKind::Limit,
                        strategy_id: self.id(),
                        reduce_only: false,
                    });
                    emitted_buys += 1;
                }
            }
            if sell_price > Decimal::ZERO
                && active_sell_prices.len() + emitted_sells < self.levels
                && !has_order_near(&active_sell_prices, sell_price)
            {
                let sell_qty = if is_spot {
                    if remaining_spot_sell <= Decimal::ZERO {
                        Decimal::ZERO
                    } else {
                        let slots_left = self.levels - active_sell_prices.len() - emitted_sells;
                        let target_slice = self.order_notional_usdt / sell_price;
                        let equal_share = remaining_spot_sell / Decimal::from(slots_left.max(1));
                        let mut qty = equal_share.max(target_slice).min(remaining_spot_sell);
                        if remaining_spot_sell - qty < target_slice {
                            qty = remaining_spot_sell;
                        }
                        remaining_spot_sell -= qty;
                        qty
                    }
                } else {
                    self.order_notional_usdt / sell_price
                };
                if sell_qty > Decimal::ZERO {
                    orders.push(SignalOrder {
                        side: Side::Sell,
                        price: sell_price,
                        quantity: sell_qty,
                        kind: barter_execution::order::OrderKind::Limit,
                        strategy_id: self.id(),
                        reduce_only: false,
                    });
                    emitted_sells += 1;
                }
            }
        }
        orders
    }

    fn cancel_orders(
        &self,
        instrument: &InstrumentState<BotInstrumentData>,
    ) -> Vec<OrderRequestCancel<ExchangeIndex, InstrumentIndex>> {
        let Some(price) = instrument.data.candles.last_price() else {
            return Vec::new();
        };
        if price <= Decimal::ZERO || self.levels == 0 {
            return Vec::new();
        }
        let max_dist = price * self.grid_spacing_pct * Decimal::from(self.levels + 2);
        let my_id = self.id();
        instrument
            .orders
            .0
            .values()
            .filter(|o| o.key.strategy == my_id && !matches!(o.state, ActiveOrderState::CancelInFlight(_)))
            .filter(|o| (o.price - price).abs() > max_dist)
            .map(|o| {
                OrderRequestCancel::new(
                    o.key.clone(),
                    RequestCancel::new(o.state.open_meta().map(|m| m.id.clone())),
                )
            })
            .collect()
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

    #[test]
    fn test_grid_preserves_sub_0001_price_and_spot_sell_with_open_buys() {
        use barter_execution::order::{Order, OrderKey, OrderKind, TimeInForce, id::{ClientOrderId, OrderId}, state::{ActiveOrderState, Open}};
        use barter_execution::trade::{AssetFees, Trade, TradeId};

        let instruments = IndexedInstruments::new([Instrument::new(
            ExchangeId::BinanceSpot,
            InstrumentNameInternal::new("binance_spot_pepe_usdt"),
            InstrumentNameExchange::new("PEPEUSDT"),
            Underlying::new(Asset::new_from_exchange("pepe"), Asset::new_from_exchange("usdt")),
            InstrumentQuoteAsset::UnderlyingQuote,
            InstrumentKind::Spot,
            None,
        )]);
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
            BotInstrumentData::new(60)
        })
        .build();
        let inst = state.instruments.instrument_index_mut(&InstrumentIndex(0));
        inst.data.candles.update(Utc::now(), dec!(0.00001000), dec!(1000000));
        inst.position.update_from_trade(&Trade {
            id: TradeId::new("t1"),
            order_id: OrderId::new("o1"),
            instrument: InstrumentIndex(0),
            strategy: StrategyId::new("grid"),
            time_exchange: Utc::now(),
            side: Side::Buy,
            price: dec!(0.00001000),
            quantity: dec!(10000000),
            fees: AssetFees::quote_fees(dec!(0)),
        });
        // Add an existing lower Buy order AND an unrelated strategy order AND a stale far-away grid order
        let buy_cid = ClientOrderId::random();
        inst.orders.0.insert(
            buy_cid.clone(),
            Order::new(
                OrderKey::new(ExchangeIndex(0), InstrumentIndex(0), StrategyId::new("grid"), buy_cid),
                Side::Buy,
                dec!(0.00000990),
                dec!(1000000),
                OrderKind::Limit,
                TimeInForce::GoodUntilCancelled { post_only: false },
                ActiveOrderState::Open(Open::new(OrderId::new("10"), Utc::now(), dec!(0))),
            ),
        );
        let stale_cid = ClientOrderId::random();
        inst.orders.0.insert(
            stale_cid.clone(),
            Order::new(
                OrderKey::new(ExchangeIndex(0), InstrumentIndex(0), StrategyId::new("grid"), stale_cid.clone()),
                Side::Buy,
                dec!(0.00000100),
                dec!(1000000),
                OrderKind::Limit,
                TimeInForce::GoodUntilCancelled { post_only: false },
                ActiveOrderState::Open(Open::new(OrderId::new("11"), Utc::now(), dec!(0))),
            ),
        );
        let other_cid = ClientOrderId::random();
        inst.orders.0.insert(
            other_cid.clone(),
            Order::new(
                OrderKey::new(ExchangeIndex(0), InstrumentIndex(0), StrategyId::new("trend_momentum"), other_cid),
                Side::Buy,
                dec!(0.00001000),
                dec!(1000000),
                OrderKind::Market,
                TimeInForce::ImmediateOrCancel,
                ActiveOrderState::Open(Open::new(OrderId::new("12"), Utc::now(), dec!(0))),
            ),
        );

        let strat = GridStrategy::new(dec!(0.01), 2, dec!(50));
        let signals = strat.evaluate(state.instruments.instrument_index(&InstrumentIndex(0)));
        // Must still emit 2 Sell TP orders even with active Buy orders and another strategy's order
        let sells: Vec<_> = signals.iter().filter(|s| s.side == Side::Sell).collect();
        assert_eq!(sells.len(), 2);
        assert!(sells[0].price > dec!(0.00001000));

        let cancels = strat.cancel_orders(state.instruments.instrument_index(&InstrumentIndex(0)));
        assert_eq!(cancels.len(), 1);
        assert_eq!(cancels[0].key.cid, stale_cid);
    }

    #[test]
    fn test_spot_grid_avoids_sub_min_notional_splits_and_counts_remaining_sell_qty() {
        use barter_execution::order::{Order, OrderKey, OrderKind, TimeInForce, id::{ClientOrderId, OrderId}, state::{ActiveOrderState, Open}};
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
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
            BotInstrumentData::new(60)
        })
        .build();
        let inst = state.instruments.instrument_index_mut(&InstrumentIndex(0));
        inst.data.candles.update(Utc::now(), dec!(100), dec!(1));
        // Single 50-USDT fill (0.5 @ 100) with order_notional=50 and levels=3:
        // Must emit 1 full TP sell of 0.5 instead of 3 fragments of ~16.67 USDT.
        inst.position.update_from_trade(&Trade {
            id: TradeId::new("t1"),
            order_id: OrderId::new("o1"),
            instrument: InstrumentIndex(0),
            strategy: StrategyId::new("grid"),
            time_exchange: Utc::now(),
            side: Side::Buy,
            price: dec!(100),
            quantity: dec!(0.5),
            fees: AssetFees::quote_fees(dec!(0)),
        });

        let strat = GridStrategy::new(dec!(0.01), 3, dec!(50));
        let sigs = strat.evaluate(state.instruments.instrument_index(&InstrumentIndex(0)));
        let sells: Vec<_> = sigs.iter().filter(|s| s.side == Side::Sell).collect();
        assert_eq!(sells.len(), 1);
        assert_eq!(sells[0].quantity, dec!(0.5));

        // Now add a partially-filled Sell order (orig=0.5, filled=0.3 -> remaining=0.2) and grow pos to 1.2
        let inst = state.instruments.instrument_index_mut(&InstrumentIndex(0));
        inst.position.update_from_trade(&Trade {
            id: TradeId::new("t2"),
            order_id: OrderId::new("o2"),
            instrument: InstrumentIndex(0),
            strategy: StrategyId::new("grid"),
            time_exchange: Utc::now(),
            side: Side::Buy,
            price: dec!(100),
            quantity: dec!(0.7),
            fees: AssetFees::quote_fees(dec!(0)),
        });
        let sell_cid = ClientOrderId::random();
        inst.orders.0.insert(
            sell_cid.clone(),
            Order::new(
                OrderKey::new(ExchangeIndex(0), InstrumentIndex(0), StrategyId::new("grid"), sell_cid),
                Side::Sell,
                dec!(101),
                dec!(0.5),
                OrderKind::Limit,
                TimeInForce::GoodUntilCancelled { post_only: false },
                ActiveOrderState::Open(Open::new(OrderId::new("20"), Utc::now(), dec!(0.3))),
            ),
        );
        let sigs2 = strat.evaluate(state.instruments.instrument_index(&InstrumentIndex(0)));
        let sells2: Vec<_> = sigs2.iter().filter(|s| s.side == Side::Sell).collect();
        let new_sell_total: Decimal = sells2.iter().map(|s| s.quantity).sum();
        assert_eq!(new_sell_total, dec!(1.0)); // 1.2 pos - 0.2 remaining open sell
    }

    #[test]
    fn test_spot_grid_cancel_in_flight_sell_keeps_reserving_locked_qty() {
        use barter_execution::order::{
            Order, OrderKey, OrderKind, TimeInForce,
            id::{ClientOrderId, OrderId},
            state::{ActiveOrderState, CancelInFlight, Open},
        };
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
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
            BotInstrumentData::new(60)
        })
        .build();
        let inst = state.instruments.instrument_index_mut(&InstrumentIndex(0));
        inst.data.candles.update(Utc::now(), dec!(100), dec!(1));
        inst.position.update_from_trade(&Trade {
            id: TradeId::new("t1"),
            order_id: OrderId::new("o1"),
            instrument: InstrumentIndex(0),
            strategy: StrategyId::new("grid"),
            time_exchange: Utc::now(),
            side: Side::Buy,
            price: dec!(100),
            quantity: dec!(1.0),
            fees: AssetFees::quote_fees(dec!(0)),
        });
        let sell_cid = ClientOrderId::random();
        inst.orders.0.insert(
            sell_cid.clone(),
            Order::new(
                OrderKey::new(ExchangeIndex(0), InstrumentIndex(0), StrategyId::new("grid"), sell_cid),
                Side::Sell,
                dec!(105),
                dec!(1.0),
                OrderKind::Limit,
                TimeInForce::GoodUntilCancelled { post_only: false },
                ActiveOrderState::CancelInFlight(CancelInFlight::new(Some(Open::new(
                    OrderId::new("20"),
                    Utc::now(),
                    dec!(0),
                )))),
            ),
        );

        let strat = GridStrategy::new(dec!(0.01), 2, dec!(50));
        let sigs = strat.evaluate(state.instruments.instrument_index(&InstrumentIndex(0)));
        assert!(sigs.iter().all(|s| s.side != Side::Sell));
    }
}
