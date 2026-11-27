use crate::config::RiskConfig;
use crate::market_data::BotInstrumentData;
use barter::engine::state::EngineState;
use barter::engine::state::global::DefaultGlobalData;
use barter::engine::state::instrument::data::InstrumentDataState;
use barter::engine::state::instrument::filter::InstrumentFilter;
use barter::risk::{RiskApproved, RiskManager, RiskRefused};
use barter_execution::order::request::{OrderRequestCancel, OrderRequestOpen};
use barter_execution::order::state::ActiveOrderState;
use barter_instrument::{
    Side,
    exchange::ExchangeIndex,
    instrument::{InstrumentIndex, kind::InstrumentKind},
};
use chrono::{NaiveDate, Utc};
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone)]
pub struct BotRiskManager {
    pub config: RiskConfig,
    daily_peak_usdt: Arc<Mutex<(NaiveDate, Decimal)>>,
}

impl BotRiskManager {
    pub fn new(config: RiskConfig) -> Self {
        Self {
            config,
            daily_peak_usdt: Arc::new(Mutex::new((Utc::now().date_naive(), Decimal::ZERO))),
        }
    }

    fn total_equity_usdt(&self, state: &EngineState<DefaultGlobalData, BotInstrumentData>) -> Decimal {
        let mut spot_prices: HashMap<String, Decimal> = HashMap::new();
        for inst in state.instruments.instruments(&InstrumentFilter::None) {
            if matches!(inst.instrument.kind, InstrumentKind::Spot)
                && let Some(mark) = inst
                    .data
                    .price()
                    .or_else(|| inst.position.current.as_ref().map(|p| p.price_entry_average))
            {
                let base_name = state
                    .assets
                    .asset_index(&inst.instrument.underlying.base)
                    .asset
                    .name_internal
                    .name()
                    .to_lowercase();
                spot_prices.insert(base_name, mark);
            }
        }

        let spot_and_cash: Decimal = state
            .assets
            .0
            .iter()
            .filter_map(|(key, a)| {
                let bal = a.balance.as_ref()?.value.total;
                let name = a.asset.name_internal.name().to_lowercase();
                if name == "usdt" {
                    Some(bal)
                } else if key.exchange == barter_instrument::exchange::ExchangeId::BinanceSpot {
                    spot_prices.get(&name).map(|mark| bal * *mark)
                } else {
                    None
                }
            })
            .sum();

        let futures_unrealized: Decimal = state
            .instruments
            .instruments(&InstrumentFilter::None)
            .filter_map(|inst| {
                if !matches!(inst.instrument.kind, InstrumentKind::Perpetual(_)) {
                    return None;
                }
                let pos = inst.position.current.as_ref()?;
                let mark = inst.data.price().unwrap_or(pos.price_entry_average);
                let pnl = match pos.side {
                    Side::Buy => (mark - pos.price_entry_average) * pos.quantity_abs,
                    Side::Sell => (pos.price_entry_average - mark) * pos.quantity_abs,
                };
                Some(pnl)
            })
            .sum();

        spot_and_cash + futures_unrealized
    }

    fn is_daily_drawdown_breached(
        &self,
        state: &EngineState<DefaultGlobalData, BotInstrumentData>,
    ) -> bool {
        if self.config.max_daily_drawdown_pct <= Decimal::ZERO {
            return false;
        }
        let current = self.total_equity_usdt(state);
        let today = Utc::now().date_naive();
        let mut guard = self.daily_peak_usdt.lock().unwrap();
        if guard.0 != today {
            *guard = (today, if current > Decimal::ZERO { current } else { Decimal::ZERO });
            return false;
        }
        if guard.1 <= Decimal::ZERO {
            if current > Decimal::ZERO {
                guard.1 = current;
            }
            return false;
        }
        if current <= Decimal::ZERO {
            return true;
        }
        if current > guard.1 {
            guard.1 = current;
        }
        let peak = guard.1;
        let drawdown_pct = (peak - current) * Decimal::from(100) / peak;
        drawdown_pct >= self.config.max_daily_drawdown_pct
    }
}

impl RiskManager for BotRiskManager {
    type State = EngineState<DefaultGlobalData, BotInstrumentData>;

    fn check(
        &self,
        state: &Self::State,
        cancels: impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>>,
        opens: impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>>,
    ) -> (
        impl IntoIterator<Item = RiskApproved<OrderRequestCancel<ExchangeIndex, InstrumentIndex>>>,
        impl IntoIterator<Item = RiskApproved<OrderRequestOpen<ExchangeIndex, InstrumentIndex>>>,
        impl IntoIterator<Item = RiskRefused<OrderRequestCancel<ExchangeIndex, InstrumentIndex>>>,
        impl IntoIterator<Item = RiskRefused<OrderRequestOpen<ExchangeIndex, InstrumentIndex>>>,
    ) {
        let approved_cancels: Vec<_> = cancels.into_iter().map(RiskApproved).collect();
        let refused_cancels = Vec::<RiskRefused<OrderRequestCancel<ExchangeIndex, InstrumentIndex>>>::new();

        let drawdown_breached = self.is_daily_drawdown_breached(state);
        let mut open_positions = state
            .instruments
            .instruments(&InstrumentFilter::None)
            .filter(|inst| inst.position.current.is_some() || !inst.orders.0.is_empty())
            .count();

        let mut signed_pos: HashMap<InstrumentIndex, Decimal> = HashMap::new();
        let mut resting_buy_qty: HashMap<InstrumentIndex, Decimal> = HashMap::new();
        let mut resting_sell_qty: HashMap<InstrumentIndex, Decimal> = HashMap::new();
        let mut resting_buy_notional: HashMap<InstrumentIndex, Decimal> = HashMap::new();
        let mut resting_sell_notional: HashMap<InstrumentIndex, Decimal> = HashMap::new();

        for inst in state.instruments.instruments(&InstrumentFilter::None) {
            let cur_signed = if let Some(pos) = &inst.position.current {
                let signed = match pos.side {
                    Side::Buy => pos.quantity_abs,
                    Side::Sell => -pos.quantity_abs,
                };
                signed_pos.insert(inst.key, signed);
                signed
            } else {
                Decimal::ZERO
            };
            let mut buy_orders: Vec<(Decimal, Decimal)> = Vec::new();
            let mut sell_orders: Vec<(Decimal, Decimal)> = Vec::new();
            for ord in inst.orders.0.values() {
                let rem_qty = match &ord.state {
                    ActiveOrderState::Open(open) => open.quantity_remaining(ord.quantity).max(Decimal::ZERO),
                    ActiveOrderState::OpenInFlight(_) => ord.quantity,
                    ActiveOrderState::CancelInFlight(cancel) => cancel
                        .order
                        .as_ref()
                        .map(|open| open.quantity_remaining(ord.quantity).max(Decimal::ZERO))
                        .unwrap_or(ord.quantity),
                };
                if rem_qty <= Decimal::ZERO {
                    continue;
                }
                match ord.side {
                    Side::Buy => buy_orders.push((ord.price, rem_qty)),
                    Side::Sell => sell_orders.push((ord.price, rem_qty)),
                }
            }
            buy_orders.sort_by_key(|a| a.0);
            sell_orders.sort_by_key(|a| a.0);

            let mut rem_short_offset = (-cur_signed).max(Decimal::ZERO);
            for (price, rem_qty) in buy_orders {
                *resting_buy_qty.entry(inst.key).or_default() += rem_qty;
                let offset = rem_qty.min(rem_short_offset);
                rem_short_offset -= offset;
                *resting_buy_notional.entry(inst.key).or_default() += price * (rem_qty - offset);
            }

            let mut rem_long_offset = cur_signed.max(Decimal::ZERO);
            for (price, rem_qty) in sell_orders {
                *resting_sell_qty.entry(inst.key).or_default() += rem_qty;
                let offset = rem_qty.min(rem_long_offset);
                rem_long_offset -= offset;
                *resting_sell_notional.entry(inst.key).or_default() += price * (rem_qty - offset);
            }
        }

        let mut pending_new_positions: HashSet<InstrumentIndex> = HashSet::new();
        let mut approved_opens = Vec::new();
        let mut refused_opens = Vec::new();

        for open in opens {
            let inst_state = state.instruments.instrument_index(&open.key.instrument);
            let is_spot = matches!(inst_state.instrument.kind, InstrumentKind::Spot);
            let cur_signed = signed_pos.get(&open.key.instrument).copied().unwrap_or_default();
            let cur_buy_open = resting_buy_qty.get(&open.key.instrument).copied().unwrap_or_default();
            let cur_sell_open = resting_sell_qty.get(&open.key.instrument).copied().unwrap_or_default();

            let avail_reduce = match open.state.side {
                Side::Sell if cur_signed > Decimal::ZERO => (cur_signed - cur_sell_open).max(Decimal::ZERO),
                Side::Buy if cur_signed < Decimal::ZERO => (cur_signed.abs() - cur_buy_open).max(Decimal::ZERO),
                _ => Decimal::ZERO,
            };

            if is_spot && open.state.side == Side::Sell && open.state.quantity > avail_reduce {
                let qty = open.state.quantity;
                refused_opens.push(RiskRefused::new(
                    open,
                    format!(
                        "spot sell quantity {qty} exceeds available long {avail_reduce}"
                    ),
                ));
                continue;
            }

            let reducing_qty = open.state.quantity.min(avail_reduce);
            let expanding_qty = open.state.quantity - reducing_qty;

            if expanding_qty <= Decimal::ZERO {
                if open.state.side == Side::Sell {
                    *resting_sell_qty.entry(open.key.instrument).or_default() += reducing_qty;
                } else {
                    *resting_buy_qty.entry(open.key.instrument).or_default() += reducing_qty;
                }
                approved_opens.push(RiskApproved(open));
                continue;
            }

            let effective_notional = open.state.price * expanding_qty;

            if drawdown_breached {
                refused_opens.push(RiskRefused::new(
                    open,
                    format!(
                        "daily drawdown limit {}% reached",
                        self.config.max_daily_drawdown_pct
                    ),
                ));
                continue;
            }

            if effective_notional > self.config.max_order_notional_usdt {
                refused_opens.push(RiskRefused::new(
                    open,
                    format!(
                        "order notional {effective_notional} exceeds max {}",
                        self.config.max_order_notional_usdt
                    ),
                ));
                continue;
            }

            let same_side_pos_notional = match (&inst_state.position.current, open.state.side) {
                (Some(pos), Side::Buy) if cur_signed > Decimal::ZERO => {
                    let mark = inst_state.data.price().unwrap_or(pos.price_entry_average);
                    cur_signed * mark
                }
                (Some(pos), Side::Sell) if cur_signed < Decimal::ZERO => {
                    let mark = inst_state.data.price().unwrap_or(pos.price_entry_average);
                    cur_signed.abs() * mark
                }
                _ => Decimal::ZERO,
            };
            let same_side_open_notional = match open.state.side {
                Side::Buy => resting_buy_notional.get(&open.key.instrument).copied().unwrap_or_default(),
                Side::Sell => resting_sell_notional.get(&open.key.instrument).copied().unwrap_or_default(),
            };
            if same_side_pos_notional + same_side_open_notional + effective_notional
                > self.config.max_position_notional_usdt
            {
                refused_opens.push(RiskRefused::new(
                    open,
                    format!(
                        "projected position notional {} exceeds max {}",
                        same_side_pos_notional + same_side_open_notional + effective_notional,
                        self.config.max_position_notional_usdt
                    ),
                ));
                continue;
            }

            if inst_state.position.current.is_none()
                && inst_state.orders.0.is_empty()
                && !pending_new_positions.contains(&open.key.instrument)
            {
                if open_positions >= self.config.max_open_positions {
                    refused_opens.push(RiskRefused::new(
                        open,
                        format!(
                            "open positions {} reached max {}",
                            open_positions, self.config.max_open_positions
                        ),
                    ));
                    continue;
                }
                open_positions += 1;
                pending_new_positions.insert(open.key.instrument);
            }

            match open.state.side {
                Side::Buy => {
                    *resting_buy_qty.entry(open.key.instrument).or_default() += open.state.quantity;
                    *resting_buy_notional.entry(open.key.instrument).or_default() += effective_notional;
                }
                Side::Sell => {
                    *resting_sell_qty.entry(open.key.instrument).or_default() += open.state.quantity;
                    *resting_sell_notional.entry(open.key.instrument).or_default() += effective_notional;
                }
            }
            approved_opens.push(RiskApproved(open));
        }

        (approved_cancels, approved_opens, refused_cancels, refused_opens)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use barter::engine::state::builder::EngineStateBuilder;
    use barter_execution::order::id::{ClientOrderId, StrategyId};
    use barter_execution::order::request::{RequestCancel, RequestOpen};
    use barter_execution::order::{OrderKey, OrderKind, TimeInForce};
    use barter_execution::trade::{AssetFees, Trade, TradeId};
    use barter_instrument::{
        Side, Underlying,
        asset::Asset,
        exchange::ExchangeId,
        index::IndexedInstruments,
        instrument::{
            Instrument, kind::InstrumentKind, name::InstrumentNameExchange,
            name::InstrumentNameInternal, quote::InstrumentQuoteAsset,
        },
    };
    use chrono::Utc;
    use rust_decimal_macros::dec;

    fn sample_instruments() -> IndexedInstruments {
        IndexedInstruments::new([
            Instrument::new(
                ExchangeId::BinanceSpot,
                InstrumentNameInternal::new("binance_spot_btc_usdt"),
                InstrumentNameExchange::new("BTCUSDT"),
                Underlying::new(Asset::new_from_exchange("btc"), Asset::new_from_exchange("usdt")),
                InstrumentQuoteAsset::UnderlyingQuote,
                InstrumentKind::Spot,
                None,
            ),
            Instrument::new(
                ExchangeId::BinanceSpot,
                InstrumentNameInternal::new("binance_spot_eth_usdt"),
                InstrumentNameExchange::new("ETHUSDT"),
                Underlying::new(Asset::new_from_exchange("eth"), Asset::new_from_exchange("usdt")),
                InstrumentQuoteAsset::UnderlyingQuote,
                InstrumentKind::Spot,
                None,
            ),
        ])
    }

    fn make_open(inst_idx: usize, side: Side, price: rust_decimal::Decimal, qty: rust_decimal::Decimal) -> OrderRequestOpen<ExchangeIndex, InstrumentIndex> {
        OrderRequestOpen::new(
            OrderKey::new(
                ExchangeIndex(0),
                InstrumentIndex(inst_idx),
                StrategyId::new("test"),
                ClientOrderId::random(),
            ),
            RequestOpen::new(
                side,
                price,
                qty,
                OrderKind::Market,
                TimeInForce::ImmediateOrCancel,
            ),
        )
    }

    fn default_risk() -> BotRiskManager {
        BotRiskManager::new(RiskConfig {
            max_order_notional_usdt: dec!(100),
            max_position_notional_usdt: dec!(200),
            max_open_positions: 1,
            max_daily_drawdown_pct: dec!(5),
            futures_leverage: 3,
            futures_isolated: true,
        })
    }

    #[test]
    fn test_rejects_order_exceeding_max_notional() {
        let instruments = sample_instruments();
        let state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
            BotInstrumentData::new(60)
        })
        .build();
        let risk = default_risk();
        let (acc_c, acc_o, ref_c, ref_o) = risk.check(
            &state,
            std::iter::empty(),
            [make_open(0, Side::Buy, dec!(100), dec!(2))], // notional 200 > 100
        );
        assert_eq!(acc_c.into_iter().count(), 0);
        assert_eq!(acc_o.into_iter().count(), 0);
        assert_eq!(ref_c.into_iter().count(), 0);
        assert_eq!(ref_o.into_iter().count(), 1);
    }

    #[test]
    fn test_rejects_new_position_when_max_open_positions_reached() {
        let instruments = sample_instruments();
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
            BotInstrumentData::new(60)
        })
        .build();
        state
            .instruments
            .instrument_index_mut(&InstrumentIndex(0))
            .position
            .update_from_trade(&Trade {
                id: TradeId::new("t1"),
                order_id: barter_execution::order::id::OrderId::new("o1"),
                instrument: InstrumentIndex(0),
                strategy: StrategyId::new("test"),
                time_exchange: Utc::now(),
                side: Side::Buy,
                price: dec!(100),
                quantity: dec!(1),
                fees: AssetFees::quote_fees(dec!(0)),
            });

        let risk = default_risk();
        let (_, acc_o, _, ref_o) = risk.check(
            &state,
            std::iter::empty(),
            [make_open(1, Side::Buy, dec!(50), dec!(1))], // new position on inst 1, max=1
        );
        assert_eq!(acc_o.into_iter().count(), 0);
        assert_eq!(ref_o.into_iter().count(), 1);
    }

    #[test]
    fn test_allows_cancels_and_position_closing_orders_even_when_limits_hit() {
        let instruments = sample_instruments();
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
            BotInstrumentData::new(60)
        })
        .build();
        state
            .instruments
            .instrument_index_mut(&InstrumentIndex(0))
            .position
            .update_from_trade(&Trade {
                id: TradeId::new("t1"),
                order_id: barter_execution::order::id::OrderId::new("o1"),
                instrument: InstrumentIndex(0),
                strategy: StrategyId::new("test"),
                time_exchange: Utc::now(),
                side: Side::Buy,
                price: dec!(100),
                quantity: dec!(3), // notional 300 > max_position 200
                fees: AssetFees::quote_fees(dec!(0)),
            });

        let risk = default_risk();
        let cancel = OrderRequestCancel::new(
            OrderKey::new(
                ExchangeIndex(0),
                InstrumentIndex(0),
                StrategyId::new("test"),
                ClientOrderId::random(),
            ),
            RequestCancel::new(None),
        );
        let close_order = make_open(0, Side::Sell, dec!(100), dec!(3)); // notional 300, reduces Buy pos
        let (acc_c, acc_o, ref_c, ref_o) = risk.check(&state, [cancel], [close_order]);
        assert_eq!(acc_c.into_iter().count(), 1);
        assert_eq!(acc_o.into_iter().count(), 1);
        assert_eq!(ref_c.into_iter().count(), 0);
        assert_eq!(ref_o.into_iter().count(), 0);
    }

    #[test]
    fn test_enforces_batch_notional_and_uses_quantity_abs_after_partial_close() {
        let instruments = sample_instruments();
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
            BotInstrumentData::new(60)
        })
        .build();
        // Open 2 @ 100 (=200), then close 1.5 @ 100 => quantity_abs=0.5 (notional 50), quantity_abs_max=2
        state
            .instruments
            .instrument_index_mut(&InstrumentIndex(0))
            .position
            .update_from_trade(&Trade {
                id: TradeId::new("t1"),
                order_id: barter_execution::order::id::OrderId::new("o1"),
                instrument: InstrumentIndex(0),
                strategy: StrategyId::new("test"),
                time_exchange: Utc::now(),
                side: Side::Buy,
                price: dec!(100),
                quantity: dec!(2),
                fees: AssetFees::quote_fees(dec!(0)),
            });
        state
            .instruments
            .instrument_index_mut(&InstrumentIndex(0))
            .position
            .update_from_trade(&Trade {
                id: TradeId::new("t2"),
                order_id: barter_execution::order::id::OrderId::new("o2"),
                instrument: InstrumentIndex(0),
                strategy: StrategyId::new("test"),
                time_exchange: Utc::now(),
                side: Side::Sell,
                price: dec!(100),
                quantity: dec!(1.5),
                fees: AssetFees::quote_fees(dec!(0)),
            });

        let risk = default_risk(); // max_order=100, max_pos=200
        // Three 80-USDT orders in one tick: existing 50 + 80 = 130 (ok), +80 = 210 (>200, refused), +80 refused
        let opens = [
            make_open(0, Side::Buy, dec!(80), dec!(1)),
            make_open(0, Side::Buy, dec!(80), dec!(1)),
            make_open(0, Side::Buy, dec!(80), dec!(1)),
        ];
        let (_, acc_o, _, ref_o) = risk.check(&state, std::iter::empty(), opens);
        assert_eq!(acc_o.into_iter().count(), 1);
        assert_eq!(ref_o.into_iter().count(), 2);
    }

    #[test]
    fn test_daily_drawdown_blocks_new_opens() {
        use barter::Timed;
        use barter_execution::balance::Balance;

        let instruments = sample_instruments();
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
            BotInstrumentData::new(60)
        })
        .build();
        let risk = default_risk(); // max_daily_drawdown_pct = 5%

        // Set initial USDT balance to 1000
        for (asset, asset_state) in state.assets.0.iter_mut() {
            if asset.asset.name().eq_ignore_ascii_case("usdt") {
                asset_state.balance = Some(Timed::new(Balance::new(dec!(1000), dec!(1000)), Utc::now()));
            }
        }
        let (_, acc1, _, _) = risk.check(
            &state,
            std::iter::empty(),
            [make_open(0, Side::Buy, dec!(50), dec!(1))],
        );
        assert_eq!(acc1.into_iter().count(), 1);

        // Drop USDT balance by 6% to 940 -> new open must be refused
        for (asset, asset_state) in state.assets.0.iter_mut() {
            if asset.asset.name().eq_ignore_ascii_case("usdt") {
                asset_state.balance = Some(Timed::new(Balance::new(dec!(940), dec!(940)), Utc::now()));
            }
        }
        let (_, acc2, _, ref2) = risk.check(
            &state,
            std::iter::empty(),
            [make_open(0, Side::Buy, dec!(50), dec!(1))],
        );
        assert_eq!(acc2.into_iter().count(), 0);
        assert_eq!(ref2.into_iter().count(), 1);
    }

    #[test]
    fn test_spot_buy_does_not_false_trigger_daily_drawdown() {
        use barter::Timed;
        use barter_execution::balance::Balance;

        let instruments = sample_instruments();
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
            BotInstrumentData::new(60)
        })
        .build();
        let risk = default_risk(); // max_daily_drawdown_pct = 5%

        for (asset, asset_state) in state.assets.0.iter_mut() {
            if asset.asset.name().eq_ignore_ascii_case("usdt") {
                asset_state.balance = Some(Timed::new(Balance::new(dec!(1000), dec!(1000)), Utc::now()));
            }
        }
        let (_, acc1, _, _) = risk.check(
            &state,
            std::iter::empty(),
            [make_open(0, Side::Buy, dec!(100), dec!(1))],
        );
        assert_eq!(acc1.into_iter().count(), 1);

        // Simulate buying 1 BTC @ 100: USDT drops by 10% (1000 -> 900), BTC balance = 1, Spot position worth 100.
        for (asset, asset_state) in state.assets.0.iter_mut() {
            let name = asset.asset.name();
            if name.eq_ignore_ascii_case("usdt") {
                asset_state.balance = Some(Timed::new(Balance::new(dec!(900), dec!(900)), Utc::now()));
            } else if name.eq_ignore_ascii_case("btc") {
                asset_state.balance = Some(Timed::new(Balance::new(dec!(1), dec!(1)), Utc::now()));
            }
        }
        state
            .instruments
            .instrument_index_mut(&InstrumentIndex(0))
            .data
            .candles
            .update(Utc::now(), dec!(100), dec!(1));
        state
            .instruments
            .instrument_index_mut(&InstrumentIndex(0))
            .position
            .update_from_trade(&Trade {
                id: TradeId::new("t1"),
                order_id: barter_execution::order::id::OrderId::new("o1"),
                instrument: InstrumentIndex(0),
                strategy: StrategyId::new("test"),
                time_exchange: Utc::now(),
                side: Side::Buy,
                price: dec!(100),
                quantity: dec!(1),
                fees: AssetFees::quote_fees(dec!(0)),
            });

        let (_, acc2, _, ref2) = risk.check(
            &state,
            std::iter::empty(),
            [make_open(0, Side::Buy, dec!(50), dec!(1))],
        );
        assert_eq!(acc2.into_iter().count(), 1);
        assert_eq!(ref2.into_iter().count(), 0);
    }

    #[test]
    fn test_futures_flip_order_enforces_risk_limits() {
        use barter_instrument::instrument::kind::perpetual::PerpetualContract;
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
        state
            .instruments
            .instrument_index_mut(&InstrumentIndex(0))
            .position
            .update_from_trade(&Trade {
                id: TradeId::new("t1"),
                order_id: barter_execution::order::id::OrderId::new("o1"),
                instrument: InstrumentIndex(0),
                strategy: StrategyId::new("test"),
                time_exchange: Utc::now(),
                side: Side::Buy,
                price: dec!(100),
                quantity: dec!(0.5), // Long 50 USDT
                fees: AssetFees::quote_fees(dec!(0)),
            });

        let risk = default_risk(); // max_order=100, max_pos=200
        // Sell 3 @ 100 flips to Short 2.5 (net new notional 250 > max_order 100) -> REFUSED
        let (_, acc, _, ref_o) = risk.check(
            &state,
            std::iter::empty(),
            [make_open(0, Side::Sell, dec!(100), dec!(3))],
        );
        assert_eq!(acc.into_iter().count(), 0);
        assert_eq!(ref_o.into_iter().count(), 1);

        // Sell 1 @ 100 flips to Short 0.5 (net new notional 50 <= max_order 100) -> APPROVED
        let (_, acc2, _, ref_o2) = risk.check(
            &state,
            std::iter::empty(),
            [make_open(0, Side::Sell, dec!(100), dec!(1))],
        );
        assert_eq!(acc2.into_iter().count(), 1);
        assert_eq!(ref_o2.into_iter().count(), 0);
    }

    #[test]
    fn test_futures_unrealized_loss_and_wipeout_trigger_daily_drawdown() {
        use barter::Timed;
        use barter_execution::balance::Balance;
        use barter_instrument::instrument::kind::perpetual::PerpetualContract;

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
        for (asset, asset_state) in state.assets.0.iter_mut() {
            if asset.asset.name().eq_ignore_ascii_case("usdt") {
                asset_state.balance = Some(Timed::new(Balance::new(dec!(1000), dec!(1000)), Utc::now()));
            }
        }
        let risk = default_risk(); // 5% drawdown
        let (_, acc1, _, _) = risk.check(&state, std::iter::empty(), [make_open(0, Side::Buy, dec!(50), dec!(1))]);
        assert_eq!(acc1.into_iter().count(), 1);

        // Open Futures Long 1 @ 100, then price drops to 40 -> unrealized loss -60 -> equity 940 (6% >= 5%)
        let inst = state.instruments.instrument_index_mut(&InstrumentIndex(0));
        inst.position.update_from_trade(&Trade {
            id: TradeId::new("t1"),
            order_id: barter_execution::order::id::OrderId::new("o1"),
            instrument: InstrumentIndex(0),
            strategy: StrategyId::new("test"),
            time_exchange: Utc::now(),
            side: Side::Buy,
            price: dec!(100),
            quantity: dec!(1),
            fees: AssetFees::quote_fees(dec!(0)),
        });
        inst.data.candles.update(Utc::now(), dec!(40), dec!(1));
        let (_, acc2, _, ref2) = risk.check(&state, std::iter::empty(), [make_open(0, Side::Buy, dec!(40), dec!(1))]);
        assert_eq!(acc2.into_iter().count(), 0);
        assert_eq!(ref2.into_iter().count(), 1);

        // Total wipeout (equity <= 0) must still trigger drawdown
        for (asset, asset_state) in state.assets.0.iter_mut() {
            if asset.asset.name().eq_ignore_ascii_case("usdt") {
                asset_state.balance = Some(Timed::new(Balance::new(dec!(0), dec!(0)), Utc::now()));
            }
        }
        assert!(risk.is_daily_drawdown_breached(&state));
    }

    #[test]
    fn test_open_orders_batch_reducing_and_spot_no_short_enforced() {
        use barter_execution::order::{Order, OrderKind, TimeInForce, id::OrderId, state::{ActiveOrderState, Open}};

        let instruments = sample_instruments();
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
            BotInstrumentData::new(60)
        })
        .build();
        // Resting open Buy order on inst 0 (notional 150) counts toward max_open_positions=1 & max_pos=200
        let open_req = make_open(0, Side::Buy, dec!(100), dec!(1.5));
        state
            .instruments
            .instrument_index_mut(&InstrumentIndex(0))
            .orders
            .0
            .insert(
                open_req.key.cid.clone(),
                Order::new(
                    OrderKey::new(ExchangeIndex(0), InstrumentIndex(0), StrategyId::new("test"), open_req.key.cid),
                    Side::Buy,
                    dec!(100),
                    dec!(1.5),
                    OrderKind::Limit,
                    TimeInForce::GoodUntilCancelled { post_only: false },
                    ActiveOrderState::Open(Open::new(OrderId::new("1"), Utc::now(), dec!(0))),
                ),
            );

        let risk = default_risk(); // max_order=100, max_pos=200, max_open_positions=1
        // New position on inst 1 must be refused because inst 0 has an open order
        let (_, acc_other, _, ref_other) = risk.check(&state, std::iter::empty(), [make_open(1, Side::Buy, dec!(50), dec!(1))]);
        assert_eq!(acc_other.into_iter().count(), 0);
        assert_eq!(ref_other.into_iter().count(), 1);

        // Additional Buy 0.6 @ 100 on inst 0 -> 150 + 60 = 210 > 200 -> refused
        let (_, acc_same, _, ref_same) = risk.check(&state, std::iter::empty(), [make_open(0, Side::Buy, dec!(100), dec!(0.6))]);
        assert_eq!(acc_same.into_iter().count(), 0);
        assert_eq!(ref_same.into_iter().count(), 1);

        // Spot Sell on flat inst 1 must be refused
        let (_, acc_short, _, ref_short) = risk.check(&state, std::iter::empty(), [make_open(1, Side::Sell, dec!(50), dec!(1))]);
        assert_eq!(acc_short.into_iter().count(), 0);
        assert_eq!(ref_short.into_iter().count(), 1);
    }

    #[test]
    fn test_spot_grid_multi_level_tp_sell_batch_approved() {
        let instruments = sample_instruments();
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
            BotInstrumentData::new(60)
        })
        .build();
        state
            .instruments
            .instrument_index_mut(&InstrumentIndex(0))
            .position
            .update_from_trade(&Trade {
                id: TradeId::new("t1"),
                order_id: barter_execution::order::id::OrderId::new("o1"),
                instrument: InstrumentIndex(0),
                strategy: StrategyId::new("grid"),
                time_exchange: Utc::now(),
                side: Side::Buy,
                price: dec!(100),
                quantity: dec!(1.0),
                fees: AssetFees::quote_fees(dec!(0)),
            });

        let risk = default_risk();
        let batch = [
            make_open(0, Side::Sell, dec!(101), dec!(0.333)),
            make_open(0, Side::Sell, dec!(102), dec!(0.333)),
            make_open(0, Side::Sell, dec!(103), dec!(0.334)),
            make_open(0, Side::Sell, dec!(104), dec!(0.01)), // exceeds 1.0 -> refused
        ];
        let (_, acc, _, ref_o) = risk.check(&state, std::iter::empty(), batch);
        assert_eq!(acc.into_iter().count(), 3);
        assert_eq!(ref_o.into_iter().count(), 1);
    }

    #[test]
    fn test_futures_resting_opposite_order_prevents_unbounded_reducing_bypass() {
        use barter_execution::order::{Order, OrderKind, TimeInForce, id::OrderId, state::{ActiveOrderState, Open}};
        use barter_instrument::instrument::kind::perpetual::PerpetualContract;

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
            strategy: StrategyId::new("grid"),
            time_exchange: Utc::now(),
            side: Side::Buy,
            price: dec!(150),
            quantity: dec!(1.0),
            fees: AssetFees::quote_fees(dec!(0)),
        });
        let rest_cid = ClientOrderId::random();
        inst.orders.0.insert(
            rest_cid.clone(),
            Order::new(
                OrderKey::new(ExchangeIndex(0), InstrumentIndex(0), StrategyId::new("grid"), rest_cid),
                Side::Sell,
                dec!(155),
                dec!(1.0), // already covers full 1.0 long
                OrderKind::Limit,
                TimeInForce::GoodUntilCancelled { post_only: false },
                ActiveOrderState::Open(Open::new(OrderId::new("10"), Utc::now(), dec!(0))),
            ),
        );

        let risk = default_risk(); // max_order=100
        // Another Sell 1.0 @ 150 has expanding_qty = 1.0 -> notional 150 > max_order 100 -> must be refused
        let (_, acc, _, ref_o) = risk.check(
            &state,
            std::iter::empty(),
            [make_open(0, Side::Sell, dec!(150), dec!(1.0))],
        );
        assert_eq!(acc.into_iter().count(), 0);
        assert_eq!(ref_o.into_iter().count(), 1);
    }

    #[test]
    fn test_futures_reducing_tp_order_does_not_overcount_same_side_notional() {
        use barter_execution::order::{Order, OrderKind, TimeInForce, id::OrderId, state::{ActiveOrderState, Open}};
        use barter_instrument::instrument::kind::perpetual::PerpetualContract;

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
            quantity: dec!(1.0),
            fees: AssetFees::quote_fees(dec!(0)),
        });
        let tp_cid = ClientOrderId::random();
        inst.orders.0.insert(
            tp_cid.clone(),
            Order::new(
                OrderKey::new(ExchangeIndex(0), InstrumentIndex(0), StrategyId::new("smart_dca"), tp_cid),
                Side::Sell,
                dec!(105),
                dec!(1.0), // purely reducing TP sell
                OrderKind::Limit,
                TimeInForce::GoodUntilCancelled { post_only: false },
                ActiveOrderState::Open(Open::new(OrderId::new("10"), Utc::now(), dec!(0))),
            ),
        );

        let risk = default_risk(); // max_order=100, max_pos=200
        // Flip Sell 1.0 @ 100 has expanding_qty = 1.0 (notional 100); resting TP Sell 1.0 @ 105 offsets Long 1.0
        // so projected short notional is 100 <= 200 (not 205) -> APPROVED.
        let (_, acc, _, ref_o) = risk.check(
            &state,
            std::iter::empty(),
            [make_open(0, Side::Sell, dec!(100), dec!(1.0))],
        );
        assert_eq!(acc.into_iter().count(), 1);
        assert_eq!(ref_o.into_iter().count(), 0);
    }

    #[test]
    fn test_risk_counts_cancel_in_flight_orders_until_confirmed() {
        use barter_execution::order::{
            Order, OrderKind, TimeInForce,
            id::OrderId,
            state::{ActiveOrderState, CancelInFlight, Open},
        };

        let instruments = sample_instruments();
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData, |_| {
            BotInstrumentData::new(60)
        })
        .build();
        let inst = state.instruments.instrument_index_mut(&InstrumentIndex(0));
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
                    OrderId::new("10"),
                    Utc::now(),
                    dec!(0),
                )))),
            ),
        );

        let risk = default_risk(); // max_order=100, max_pos=200
        // Spot sell while CancelInFlight sell still locks 1.0 BTC -> must be refused
        let (_, acc_spot, _, ref_spot) = risk.check(
            &state,
            std::iter::empty(),
            [make_open(0, Side::Sell, dec!(105), dec!(0.5))],
        );
        assert_eq!(acc_spot.into_iter().count(), 0);
        assert_eq!(ref_spot.into_iter().count(), 1);

        // CancelInFlight Buy on flat inst 1 (notional 150) counts toward max_pos=200
        let buy_cid = ClientOrderId::random();
        state
            .instruments
            .instrument_index_mut(&InstrumentIndex(1))
            .orders
            .0
            .insert(
                buy_cid.clone(),
                Order::new(
                    OrderKey::new(ExchangeIndex(0), InstrumentIndex(1), StrategyId::new("grid"), buy_cid),
                    Side::Buy,
                    dec!(150),
                    dec!(1.0),
                    OrderKind::Limit,
                    TimeInForce::GoodUntilCancelled { post_only: false },
                    ActiveOrderState::CancelInFlight(CancelInFlight::new(None)),
                ),
            );
        let (_, acc_buy, _, ref_buy) = risk.check(
            &state,
            std::iter::empty(),
            [make_open(1, Side::Buy, dec!(60), dec!(1.0))],
        );
        assert_eq!(acc_buy.into_iter().count(), 0);
        assert_eq!(ref_buy.into_iter().count(), 1);
    }
}
