use crate::config::RiskConfig;
use crate::market_data::BotInstrumentData;
use barter::engine::state::EngineState;
use barter::engine::state::global::DefaultGlobalData;
use barter::risk::{RiskApproved, RiskManager, RiskRefused};
use barter_execution::order::request::{OrderRequestCancel, OrderRequestOpen};
use barter_instrument::{exchange::ExchangeIndex, instrument::InstrumentIndex};

#[derive(Debug, Clone)]
pub struct BotRiskManager {
    pub config: RiskConfig,
}

impl BotRiskManager {
    pub fn new(config: RiskConfig) -> Self {
        Self { config }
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

        let mut open_positions = state
            .instruments
            .instruments(&barter::engine::state::instrument::filter::InstrumentFilter::None)
            .filter(|inst| inst.position.current.is_some())
            .count();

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
                .map(|p| p.price_entry_average * p.quantity_abs_max)
                .unwrap_or_default();
            if existing_notional + order_notional > self.config.max_position_notional_usdt {
                refused_opens.push(RiskRefused::new(
                    open,
                    format!(
                        "projected position notional {} exceeds max {}",
                        existing_notional + order_notional,
                        self.config.max_position_notional_usdt
                    ),
                ));
                continue;
            }

            if inst_state.position.current.is_none() {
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
}
