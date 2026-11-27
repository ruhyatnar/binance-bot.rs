use crate::config::RiskConfig;
use crate::market_data::BotInstrumentData;
use barter::engine::state::EngineState;
use barter::engine::state::global::DefaultGlobalData;
use barter::risk::{RiskApproved, RiskManager, RiskRefused};
use barter_execution::order::request::{OrderRequestCancel, OrderRequestOpen};
use barter_instrument::{exchange::ExchangeIndex, instrument::InstrumentIndex};
use chrono::{NaiveDate, Utc};
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

#[derive(Debug)]
pub struct BotRiskManager {
    pub config: RiskConfig,
    daily_peak_usdt: Mutex<(NaiveDate, Decimal)>,
}

impl Clone for BotRiskManager {
    fn clone(&self) -> Self {
        let peak = *self.daily_peak_usdt.lock().unwrap();
        Self {
            config: self.config.clone(),
            daily_peak_usdt: Mutex::new(peak),
        }
    }
}

impl BotRiskManager {
    pub fn new(config: RiskConfig) -> Self {
        Self {
            config,
            daily_peak_usdt: Mutex::new((Utc::now().date_naive(), Decimal::ZERO)),
        }
    }

    fn usdt_equity(&self, state: &EngineState<DefaultGlobalData, BotInstrumentData>) -> Decimal {
        state
            .assets
            .assets()
            .filter(|a| a.asset.name_internal.name().eq_ignore_ascii_case("usdt"))
            .filter_map(|a| a.balance.as_ref().map(|b| b.value.total))
            .sum()
    }

    fn is_daily_drawdown_breached(
        &self,
        state: &EngineState<DefaultGlobalData, BotInstrumentData>,
    ) -> bool {
        if self.config.max_daily_drawdown_pct <= Decimal::ZERO {
            return false;
        }
        let current = self.usdt_equity(state);
        if current <= Decimal::ZERO {
            return false;
        }
        let today = Utc::now().date_naive();
        let mut guard = self.daily_peak_usdt.lock().unwrap();
        if guard.0 != today {
            *guard = (today, current);
            return false;
        }
        if current > guard.1 {
            guard.1 = current;
        }
        let peak = guard.1;
        if peak <= Decimal::ZERO {
            return false;
        }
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
            .instruments(&barter::engine::state::instrument::filter::InstrumentFilter::None)
            .filter(|inst| inst.position.current.is_some())
            .count();

        let mut pending_notional: HashMap<InstrumentIndex, Decimal> = HashMap::new();
        let mut pending_new_positions: HashSet<InstrumentIndex> = HashSet::new();
        let mut approved_opens = Vec::new();
        let mut refused_opens = Vec::new();

        for open in opens {
            let inst_state = state.instruments.instrument_index(&open.key.instrument);
            let order_notional = open.state.price * open.state.quantity;

            // Always allow risk-reducing orders (closing or reducing an opposite-side position)
            if let Some(pos) = &inst_state.position.current {
                if pos.side != open.state.side {
                    approved_opens.push(RiskApproved(open));
                    continue;
                }
            }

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

            if order_notional > self.config.max_order_notional_usdt {
                refused_opens.push(RiskRefused::new(
                    open,
                    format!(
                        "order notional {order_notional} exceeds max {}",
                        self.config.max_order_notional_usdt
                    ),
                ));
                continue;
            }

            let existing_notional = inst_state
                .position
                .current
                .as_ref()
                .map(|p| p.price_entry_average * p.quantity_abs)
                .unwrap_or_default();
            let batch_notional = pending_notional
                .get(&open.key.instrument)
                .copied()
                .unwrap_or_default();
            if existing_notional + batch_notional + order_notional > self.config.max_position_notional_usdt {
                refused_opens.push(RiskRefused::new(
                    open,
                    format!(
                        "projected position notional {} exceeds max {}",
                        existing_notional + batch_notional + order_notional,
                        self.config.max_position_notional_usdt
                    ),
                ));
                continue;
            }

            if inst_state.position.current.is_none()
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

            *pending_notional.entry(open.key.instrument).or_default() += order_notional;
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
        let state = EngineStateBuilder::new(&instruments, DefaultGlobalData::default(), |_| {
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
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData::default(), |_| {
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
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData::default(), |_| {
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
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData::default(), |_| {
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
        let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData::default(), |_| {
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
}
