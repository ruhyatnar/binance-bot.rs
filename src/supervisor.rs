use crate::config::{BotConfig, MarketKind, PairEntry, TradingMode};
use crate::execution::{
    BinanceExecutionConfig, futures::BinanceFuturesClient, spot::BinanceSpotClient,
};
use crate::market_data::BotInstrumentData;
use crate::risk::BotRiskManager;
use crate::scanner::{BinanceScanner, merge_universe};
use crate::strategy::StrategyRouter;
use anyhow::Result;
use barter::EngineEvent;
use barter::engine::Engine;
use barter::engine::clock::{EngineClock, LiveClock};
use barter::engine::state::EngineState;
use barter::engine::state::builder::EngineStateBuilder;
use barter::engine::state::global::DefaultGlobalData;
use barter::engine::state::instrument::filter::InstrumentFilter;
use barter::engine::state::position::Position;
use barter::engine::state::trading::TradingState;
use barter::execution::builder::ExecutionBuilder;
use barter::statistic::time::Daily;
use barter::system::builder::{AuditMode, EngineFeedMode, SystemBuild};
use barter_data::event::DataKind;
use barter_execution::UnindexedAccountSnapshot;
use barter_execution::balance::{AssetBalance, Balance};
use barter_execution::client::ExecutionClient;
use barter_execution::client::mock::MockExecutionConfig;
use barter_instrument::asset::{QuoteAsset, name::AssetNameExchange};
use barter_instrument::exchange::ExchangeId;
use barter_instrument::instrument::{InstrumentIndex, kind::InstrumentKind};
use chrono::Utc;
use futures::stream::{self, StreamExt};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use tracing::{info, warn};

pub struct UniverseSupervisor;

impl UniverseSupervisor {
    pub async fn run(config: BotConfig) -> Result<()> {
        let scanner = BinanceScanner::new(config.testnet)?;
        let mut open_positions: Vec<PairEntry> = Vec::new();
        let mut universe = match scanner.scan_universe(&config, &open_positions).await {
            Ok(u) if !u.is_empty() => u,
            Ok(_) => merge_universe(&config.static_pairs, &[], &[]),
            Err(err) => {
                warn!(?err, "initial universe scan failed, falling back to static_pairs");
                merge_universe(&config.static_pairs, &[], &[])
            }
        };

        if universe.is_empty() {
            anyhow::bail!("universe is empty: configure at least one static_pair or enable scanner");
        }

        let mut mock_usdt_balances: HashMap<ExchangeId, Decimal> = HashMap::from([
            (ExchangeId::BinanceSpot, dec!(10_000)),
            (ExchangeId::BinanceFuturesUsd, dec!(10_000)),
        ]);
        let risk = BotRiskManager::new(config.risk.clone());
        let mut carried_positions: HashMap<(String, MarketKind), Position<QuoteAsset, InstrumentIndex>> =
            HashMap::new();

        loop {
            info!(
                mode = ?config.mode,
                pairs = ?universe.iter().map(|p| format!("{}:{:?}", p.symbol, p.market)).collect::<Vec<_>>(),
                "starting trading engine session"
            );

            let spot_symbols: Vec<String> = universe
                .iter()
                .filter(|p| p.market == MarketKind::Spot)
                .map(|p| p.symbol.to_uppercase())
                .collect();
            let futures_symbols: Vec<String> = universe
                .iter()
                .filter(|p| p.market == MarketKind::Futures)
                .map(|p| p.symbol.to_uppercase())
                .collect();

            if config.mode == TradingMode::Mock {
                validate_mock_universe(&futures_symbols)?;
            }

            let instruments = scanner.build_indexed_instruments(&universe).await?;
            let symbol_filters = scanner.fetch_symbol_filters(&universe).await;
            let market_stream =
                crate::ws_market_stream::init_binance_ws_market_stream(&instruments, config.testnet)
                    .await?;

            let mut exec_builder = ExecutionBuilder::new(&instruments);
            match config.mode {
                TradingMode::Mock => {
                    if !spot_symbols.is_empty() {
                        let bal = mock_usdt_balances
                            .get(&ExchangeId::BinanceSpot)
                            .copied()
                            .unwrap_or(dec!(10_000));
                        exec_builder = exec_builder.add_mock(
                            mock_config(ExchangeId::BinanceSpot, bal),
                            LiveClock,
                        )?;
                    }
                }
                TradingMode::Live => {
                    let base_cfg = BinanceExecutionConfig {
                        api_key: config.api_key.clone().unwrap_or_default(),
                        api_secret: config.api_secret.clone(),
                        private_key_path: config.private_key_path.clone(),
                        private_key_passphrase: config.private_key_passphrase.clone(),
                        testnet: config.testnet,
                        futures_leverage: config.risk.futures_leverage,
                        futures_isolated: config.risk.futures_isolated,
                        symbols: Vec::new(),
                    };
                    if !spot_symbols.is_empty() {
                        let spot_cfg = BinanceExecutionConfig {
                            symbols: spot_symbols.clone(),
                            ..base_cfg.clone()
                        };
                        exec_builder = exec_builder
                            .add_live::<BinanceSpotClient>(spot_cfg, Duration::from_secs(10))?;
                    }
                    if !futures_symbols.is_empty() {
                        let fut_cfg = BinanceExecutionConfig {
                            api_key: config
                                .futures_api_key
                                .clone()
                                .or_else(|| config.api_key.clone())
                                .unwrap_or_default(),
                            api_secret: config
                                .futures_api_secret
                                .clone()
                                .or(config.api_secret.clone()),
                            symbols: futures_symbols.clone(),
                            ..base_cfg
                        };
                        let futures_client = BinanceFuturesClient::new(fut_cfg.clone());
                        let lev_results: Vec<_> = stream::iter(futures_symbols.iter().cloned())
                            .map(|sym| {
                                let fc = futures_client.clone();
                                async move { (sym.clone(), fc.configure_instrument_leverage(&sym).await) }
                            })
                            .buffer_unordered(4)
                            .collect()
                            .await;
                        for (sym, res) in lev_results {
                            if let Err(err) = res {
                                warn!(symbol = %sym, ?err, "failed to configure futures leverage");
                            }
                        }
                        exec_builder = exec_builder
                            .add_live::<BinanceFuturesClient>(fut_cfg, Duration::from_secs(10))?;
                    }
                }
            }

            let execution = exec_builder.build();
            let candle_secs = config.candle_interval_secs;
            let mut state = EngineStateBuilder::new(&instruments, DefaultGlobalData::default(), |_| {
                BotInstrumentData::new(candle_secs)
            })
            .time_engine_start(LiveClock.time())
            .trading_state(TradingState::Enabled)
            .build();

            let kline_targets: Vec<(InstrumentIndex, String, MarketKind)> = state
                .instruments
                .instruments(&InstrumentFilter::None)
                .map(|inst| {
                    let sym = inst.instrument.name_exchange.name().to_string();
                    let market = match inst.instrument.kind {
                        InstrumentKind::Perpetual(_) => MarketKind::Futures,
                        _ => MarketKind::Spot,
                    };
                    (inst.key, sym, market)
                })
                .collect();
            let warmups: Vec<_> = stream::iter(kline_targets)
                .map(|(idx, sym, market)| {
                    let sc = &scanner;
                    async move {
                        let candles = sc.fetch_recent_klines(&sym, market, candle_secs, 50).await;
                        (idx, candles)
                    }
                })
                .buffer_unordered(4)
                .collect()
                .await;
            for (idx, candles) in warmups {
                let inst = state.instruments.instrument_index_mut(&idx);
                for candle in candles {
                    inst.data.candles.push_candle(candle);
                }
            }
            restore_carried_positions(&mut state, &carried_positions);

            let strategy = StrategyRouter::new(
                &universe,
                config.risk.max_order_notional_usdt,
                symbol_filters,
            );
            let engine = Engine::new(
                LiveClock,
                state,
                execution.execution_tx_map,
                strategy,
                risk.clone(),
            );

            let system = SystemBuild::<_, EngineEvent<DataKind>, _>::new(
                engine,
                EngineFeedMode::Iterator,
                AuditMode::Disabled,
                market_stream,
                execution.account_channel,
                execution.futures,
            )
            .init()
            .await?;

            let scan_secs = config.scanner.interval_secs.max(30);
            let mut scan_interval = tokio::time::interval(Duration::from_secs(scan_secs));
            scan_interval.tick().await; // skip immediate first tick

            enum LoopAction {
                Shutdown,
                Reload(Vec<PairEntry>),
            }

            let action = loop {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {
                        info!("received Ctrl-C, shutting down gracefully...");
                        break LoopAction::Shutdown;
                    }
                    _ = scan_interval.tick(), if config.scanner.enabled => {
                        match scanner.scan_universe(&config, &open_positions).await {
                            Ok(next_universe) if !next_universe.is_empty() => {
                                if universe_keys(&next_universe) != universe_keys(&universe) {
                                    info!("universe changed, scheduling graceful engine reload");
                                    break LoopAction::Reload(next_universe);
                                }
                            }
                            Ok(_) => {}
                            Err(err) => {
                                warn!(?err, "periodic universe scan failed");
                            }
                        }
                    }
                }
            };

            let (engine_final, _audit) = system.shutdown().await?;
            let summary = engine_final
                .trading_summary_generator(dec!(0.05))
                .generate(Daily);
            summary.print_summary();

            match action {
                LoopAction::Shutdown => return Ok(()),
                LoopAction::Reload(next_universe) => {
                    for (asset_key, asset_state) in &engine_final.state.assets.0 {
                        if asset_key.asset.name().eq_ignore_ascii_case("usdt") {
                            if let Some(bal) = &asset_state.balance {
                                mock_usdt_balances.insert(asset_key.exchange, bal.value.total);
                            }
                        }
                    }
                    carried_positions = extract_carried_positions(&engine_final.state);
                    open_positions = extract_open_position_pairs(&engine_final, &universe);
                    universe = merge_universe(&config.static_pairs, &open_positions, &next_universe);
                }
            }
        }
    }
}

fn universe_keys(universe: &[PairEntry]) -> HashSet<(String, MarketKind)> {
    universe
        .iter()
        .map(|p| (p.symbol.to_uppercase(), p.market))
        .collect()
}

fn extract_open_position_pairs<Clock, ExTxs, Strat, Risk>(
    engine: &Engine<
        Clock,
        barter::engine::state::EngineState<DefaultGlobalData, BotInstrumentData>,
        ExTxs,
        Strat,
        Risk,
    >,
    current_universe: &[PairEntry],
) -> Vec<PairEntry> {
    let mut out = Vec::new();
    for inst in engine.state.instruments.instruments(&InstrumentFilter::None) {
        if inst.position.current.is_some() {
            let sym = inst.instrument.name_exchange.name().to_uppercase();
            let market = match inst.instrument.kind {
                barter_instrument::instrument::kind::InstrumentKind::Perpetual(_) => {
                    MarketKind::Futures
                }
                _ => MarketKind::Spot,
            };
            let strategies = current_universe
                .iter()
                .find(|p| p.symbol.eq_ignore_ascii_case(&sym) && p.market == market)
                .map(|p| p.strategies.clone())
                .unwrap_or_else(|| vec!["trend_momentum".into()]);
            out.push(PairEntry {
                symbol: sym,
                market,
                strategies,
            });
        }
    }
    out
}

fn validate_mock_universe(futures_symbols: &[String]) -> Result<()> {
    if !futures_symbols.is_empty() {
        anyhow::bail!(
            "mode = \"mock\" only supports Spot pairs (barter MockExchange does not support Futures/Perpetual {:?}). Remove Futures pairs or set mode = \"live\" with BINANCE_TESTNET=true.",
            futures_symbols
        );
    }
    Ok(())
}

fn extract_carried_positions(
    state: &EngineState<DefaultGlobalData, BotInstrumentData>,
) -> HashMap<(String, MarketKind), Position<QuoteAsset, InstrumentIndex>> {
    let mut out = HashMap::new();
    for inst in state.instruments.instruments(&InstrumentFilter::None) {
        if let Some(pos) = &inst.position.current {
            let sym = inst.instrument.name_exchange.name().to_uppercase();
            let market = match inst.instrument.kind {
                InstrumentKind::Perpetual(_) => MarketKind::Futures,
                _ => MarketKind::Spot,
            };
            out.insert((sym, market), pos.clone());
        }
    }
    out
}

fn restore_carried_positions(
    state: &mut EngineState<DefaultGlobalData, BotInstrumentData>,
    carried: &HashMap<(String, MarketKind), Position<QuoteAsset, InstrumentIndex>>,
) {
    if carried.is_empty() {
        return;
    }
    for inst in state.instruments.instruments_mut(&InstrumentFilter::None) {
        let sym = inst.instrument.name_exchange.name().to_uppercase();
        let market = match inst.instrument.kind {
            InstrumentKind::Perpetual(_) => MarketKind::Futures,
            _ => MarketKind::Spot,
        };
        if let Some(prev) = carried.get(&(sym, market)) {
            let mut restored = prev.clone();
            restored.instrument = inst.key;
            inst.position.current = Some(restored);
        }
    }
}

fn mock_config(exchange: ExchangeId, initial_usdt: Decimal) -> MockExecutionConfig {
    let snapshot = UnindexedAccountSnapshot::new(
        exchange,
        vec![AssetBalance::new(
            AssetNameExchange::new("usdt"),
            Balance::new(initial_usdt, initial_usdt),
            Utc::now(),
        )],
        Vec::new(),
    );
    MockExecutionConfig::new(exchange, snapshot, 50, dec!(0.001))
}

#[cfg(test)]
mod tests {
    use super::*;
    use barter_execution::order::id::{OrderId, StrategyId};
    use barter_execution::trade::{AssetFees, Trade, TradeId};
    use barter_instrument::{
        Side, Underlying,
        asset::Asset,
        index::IndexedInstruments,
        instrument::{
            Instrument, name::InstrumentNameExchange, name::InstrumentNameInternal,
            quote::InstrumentQuoteAsset,
        },
    };

    fn make_spot_instruments(syms: &[&str]) -> IndexedInstruments {
        IndexedInstruments::new(syms.iter().map(|s| {
            let base = s.strip_suffix("USDT").unwrap_or(s).to_lowercase();
            Instrument::new(
                ExchangeId::BinanceSpot,
                InstrumentNameInternal::new(format!("binance_spot_{base}_usdt")),
                InstrumentNameExchange::new(*s),
                Underlying::new(Asset::new_from_exchange(base), Asset::new_from_exchange("usdt")),
                InstrumentQuoteAsset::UnderlyingQuote,
                InstrumentKind::Spot,
                None,
            )
        }))
    }

    #[test]
    fn test_validate_mock_universe_rejects_futures() {
        assert!(validate_mock_universe(&[]).is_ok());
        assert!(validate_mock_universe(&["BTCUSDT".into()]).is_err());
    }

    #[test]
    fn test_extract_and_restore_carried_positions_remaps_index() {
        let old_insts = make_spot_instruments(&["BTCUSDT", "ETHUSDT"]);
        let mut old_state = EngineStateBuilder::new(&old_insts, DefaultGlobalData::default(), |_| {
            BotInstrumentData::new(60)
        })
        .build();
        old_state
            .instruments
            .instrument_index_mut(&InstrumentIndex(1))
            .position
            .update_from_trade(&Trade {
                id: TradeId::new("t1"),
                order_id: OrderId::new("o1"),
                instrument: InstrumentIndex(1),
                strategy: StrategyId::new("test"),
                time_exchange: Utc::now(),
                side: Side::Buy,
                price: dec!(3000),
                quantity: dec!(0.5),
                fees: AssetFees::quote_fees(dec!(0)),
            });

        let carried = extract_carried_positions(&old_state);
        assert_eq!(carried.len(), 1);

        // New universe has ETHUSDT at index 0 instead of 1
        let new_insts = make_spot_instruments(&["ETHUSDT"]);
        let mut new_state = EngineStateBuilder::new(&new_insts, DefaultGlobalData::default(), |_| {
            BotInstrumentData::new(60)
        })
        .build();
        restore_carried_positions(&mut new_state, &carried);

        let restored = new_state
            .instruments
            .instrument_index(&InstrumentIndex(0))
            .position
            .current
            .as_ref()
            .expect("ETHUSDT position should be restored");
        assert_eq!(restored.instrument, InstrumentIndex(0));
        assert_eq!(restored.quantity_abs, dec!(0.5));
        assert_eq!(restored.price_entry_average, dec!(3000));
    }
}
