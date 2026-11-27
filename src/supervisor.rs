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
use barter::engine::state::builder::EngineStateBuilder;
use barter::engine::state::global::DefaultGlobalData;
use barter::engine::state::instrument::filter::InstrumentFilter;
use barter::engine::state::trading::TradingState;
use barter::execution::builder::ExecutionBuilder;
use barter::statistic::time::Daily;
use barter::system::builder::{AuditMode, EngineFeedMode, SystemBuild};
use barter_data::event::DataKind;
use barter_data::streams::builder::dynamic::indexed::init_indexed_multi_exchange_market_stream;
use barter_data::subscription::SubKind;
use barter_execution::UnindexedAccountSnapshot;
use barter_execution::balance::{AssetBalance, Balance};
use barter_execution::client::ExecutionClient;
use barter_execution::client::mock::MockExecutionConfig;
use barter_instrument::asset::name::AssetNameExchange;
use barter_instrument::exchange::ExchangeId;
use barter_instrument::index::IndexedInstruments;
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::HashSet;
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

        loop {
            info!(
                mode = ?config.mode,
                pairs = ?universe.iter().map(|p| format!("{}:{:?}", p.symbol, p.market)).collect::<Vec<_>>(),
                "starting trading engine session"
            );

            let instruments = scanner.build_indexed_instruments(&universe).await?;
            let market_stream = init_indexed_multi_exchange_market_stream(
                &instruments,
                &[SubKind::PublicTrades, SubKind::OrderBooksL1],
            )
            .await?;

            let has_spot = universe.iter().any(|p| p.market == MarketKind::Spot);
            let has_futures = universe.iter().any(|p| p.market == MarketKind::Futures);

            let mut exec_builder = ExecutionBuilder::new(&instruments);
            match config.mode {
                TradingMode::Mock => {
                    if has_spot {
                        exec_builder = exec_builder.add_mock(
                            mock_config(ExchangeId::BinanceSpot, dec!(10_000)),
                            LiveClock,
                        )?;
                    }
                    if has_futures {
                        exec_builder = exec_builder.add_mock(
                            mock_config(ExchangeId::BinanceFuturesUsd, dec!(10_000)),
                            LiveClock,
                        )?;
                    }
                }
                TradingMode::Live => {
                    let exec_cfg = BinanceExecutionConfig {
                        api_key: config.api_key.clone().unwrap_or_default(),
                        api_secret: config.api_secret.clone().unwrap_or_default(),
                        testnet: config.testnet,
                        futures_leverage: config.risk.futures_leverage,
                        futures_isolated: config.risk.futures_isolated,
                    };
                    if has_spot {
                        exec_builder = exec_builder
                            .add_live::<BinanceSpotClient>(exec_cfg.clone(), Duration::from_secs(10))?;
                    }
                    if has_futures {
                        let futures_client = BinanceFuturesClient::new(exec_cfg.clone());
                        for p in universe.iter().filter(|p| p.market == MarketKind::Futures) {
                            if let Err(err) = futures_client.configure_instrument_leverage(&p.symbol).await {
                                warn!(symbol = %p.symbol, ?err, "failed to configure futures leverage");
                            }
                        }
                        exec_builder = exec_builder
                            .add_live::<BinanceFuturesClient>(exec_cfg, Duration::from_secs(10))?;
                    }
                }
            }

            let execution = exec_builder.build();
            let candle_secs = config.candle_interval_secs;
            let state = EngineStateBuilder::new(&instruments, DefaultGlobalData::default(), |_| {
                BotInstrumentData::new(candle_secs)
            })
            .time_engine_start(LiveClock.time())
            .trading_state(TradingState::Enabled)
            .build();

            let strategy = StrategyRouter::new(&universe, config.risk.max_order_notional_usdt);
            let risk = BotRiskManager::new(config.risk.clone());
            let engine = Engine::new(LiveClock, state, execution.execution_tx_map, strategy, risk);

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

#[allow(dead_code)]
fn _unused_indexed(_: IndexedInstruments) {}
