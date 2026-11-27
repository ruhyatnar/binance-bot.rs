use crate::config::{BotConfig, MarketKind, PairEntry, ScannerConfig};
use anyhow::Result;
use barter_instrument::{
    Underlying,
    asset::Asset,
    exchange::ExchangeId,
    index::IndexedInstruments,
    instrument::{
        Instrument,
        kind::{InstrumentKind, perpetual::PerpetualContract},
        name::{InstrumentNameExchange, InstrumentNameInternal},
        quote::InstrumentQuoteAsset,
    },
};
use binance_sdk::{
    config::ConfigurationRestApi,
    derivatives_trading_usds_futures::{
        DerivativesTradingUsdsFuturesRestApi,
        rest_api::{
            Ticker24hrPriceChangeStatisticsParams, Ticker24hrPriceChangeStatisticsResponse,
        },
    },
    spot::{
        SpotRestApi,
        rest_api::{Ticker24hrParams, Ticker24hrResponse},
    },
};
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};
use std::str::FromStr;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TickerSummary {
    pub symbol: String,
    pub market: MarketKind,
    pub quote_volume_usdt: Decimal,
    pub price_change_pct: Decimal,
}

pub fn select_trending_pairs(tickers: &[TickerSummary], cfg: &ScannerConfig) -> Vec<PairEntry> {
    if !cfg.enabled || cfg.max_dynamic_pairs == 0 {
        return Vec::new();
    }

    let mut ranked: Vec<(&TickerSummary, Decimal)> = tickers
        .iter()
        .filter(|t| {
            cfg.markets.contains(&t.market)
                && t.symbol.ends_with("USDT")
                && t.quote_volume_usdt >= cfg.min_quote_volume_usdt
                && t.price_change_pct.abs() >= cfg.min_abs_price_change_pct
        })
        .map(|t| (t, t.price_change_pct.abs() * t.quote_volume_usdt))
        .collect();

    ranked.sort_by(|a, b| b.1.cmp(&a.1));

    ranked
        .into_iter()
        .take(cfg.max_dynamic_pairs)
        .map(|(t, _)| PairEntry {
            symbol: t.symbol.clone(),
            market: t.market,
            strategies: cfg.dynamic_strategies.clone(),
        })
        .collect()
}

pub fn merge_universe(
    static_pairs: &[PairEntry],
    open_position_pairs: &[PairEntry],
    trending_pairs: &[PairEntry],
) -> Vec<PairEntry> {
    let mut order: Vec<(String, MarketKind)> = Vec::new();
    let mut map: HashMap<(String, MarketKind), Vec<String>> = HashMap::new();

    for entry in static_pairs
        .iter()
        .chain(open_position_pairs.iter())
        .chain(trending_pairs.iter())
    {
        let key = (entry.symbol.to_uppercase(), entry.market);
        let strategies = map.entry(key.clone()).or_insert_with(|| {
            order.push(key);
            Vec::new()
        });
        for s in &entry.strategies {
            if !strategies.contains(s) {
                strategies.push(s.clone());
            }
        }
    }

    order
        .into_iter()
        .map(|key| {
            let strategies = map.remove(&key).unwrap_or_default();
            PairEntry {
                symbol: key.0,
                market: key.1,
                strategies,
            }
        })
        .collect()
}

pub struct BinanceScanner {
    pub testnet: bool,
}

impl BinanceScanner {
    pub fn new(testnet: bool) -> Result<Self> {
        Ok(Self { testnet })
    }

    pub async fn scan_universe(
        &self,
        cfg: &BotConfig,
        open_positions: &[PairEntry],
    ) -> Result<Vec<PairEntry>> {
        if !cfg.scanner.enabled {
            return Ok(merge_universe(&cfg.static_pairs, open_positions, &[]));
        }

        let rest_conf = ConfigurationRestApi::builder().build()?;
        let mut tickers = Vec::new();

        if cfg.scanner.markets.contains(&MarketKind::Spot) {
            let client = if self.testnet {
                SpotRestApi::testnet(rest_conf.clone())
            } else {
                SpotRestApi::production(rest_conf.clone())
            };
            if let Ok(resp) = client.ticker24hr(Ticker24hrParams::default()).await {
                if let Ok(Ticker24hrResponse::Ticker24hrResponse2(items)) = resp.data().await {
                    for item in items {
                        if let (Some(sym), Some(vol_s), Some(chg_s)) =
                            (item.symbol, item.quote_volume, item.price_change_percent)
                        {
                            if let (Ok(vol), Ok(chg)) =
                                (Decimal::from_str(&vol_s), Decimal::from_str(&chg_s))
                            {
                                tickers.push(TickerSummary {
                                    symbol: sym,
                                    market: MarketKind::Spot,
                                    quote_volume_usdt: vol,
                                    price_change_pct: chg,
                                });
                            }
                        }
                    }
                }
            }
        }

        if cfg.scanner.markets.contains(&MarketKind::Futures) {
            let client = if self.testnet {
                DerivativesTradingUsdsFuturesRestApi::testnet(rest_conf)
            } else {
                DerivativesTradingUsdsFuturesRestApi::production(rest_conf)
            };
            if let Ok(resp) = client
                .ticker24hr_price_change_statistics(
                    Ticker24hrPriceChangeStatisticsParams::default(),
                )
                .await
            {
                if let Ok(
                    Ticker24hrPriceChangeStatisticsResponse::Ticker24hrPriceChangeStatisticsResponse2(
                        items,
                    ),
                ) = resp.data().await
                {
                    for item in items {
                        if let (Some(sym), Some(vol_s), Some(chg_s)) =
                            (item.symbol, item.quote_volume, item.price_change_percent)
                        {
                            if let (Ok(vol), Ok(chg)) =
                                (Decimal::from_str(&vol_s), Decimal::from_str(&chg_s))
                            {
                                tickers.push(TickerSummary {
                                    symbol: sym,
                                    market: MarketKind::Futures,
                                    quote_volume_usdt: vol,
                                    price_change_pct: chg,
                                });
                            }
                        }
                    }
                }
            }
        }

        let trending = select_trending_pairs(&tickers, &cfg.scanner);
        Ok(merge_universe(&cfg.static_pairs, open_positions, &trending))
    }

    pub async fn build_indexed_instruments(
        &self,
        universe: &[PairEntry],
    ) -> Result<IndexedInstruments> {
        let mut seen = HashSet::new();
        let mut instruments = Vec::new();

        for entry in universe {
            let sym = entry.symbol.to_uppercase();
            if !seen.insert((sym.clone(), entry.market)) {
                continue;
            }
            let base = sym.strip_suffix("USDT").unwrap_or(&sym).to_lowercase();
            let quote = "usdt";
            let exchange = match entry.market {
                MarketKind::Spot => ExchangeId::BinanceSpot,
                MarketKind::Futures => ExchangeId::BinanceFuturesUsd,
            };
            let base_asset = Asset::new_from_exchange(base.as_str());
            let quote_asset = Asset::new_from_exchange(quote);
            let kind = match entry.market {
                MarketKind::Spot => InstrumentKind::Spot,
                MarketKind::Futures => InstrumentKind::Perpetual(PerpetualContract {
                    contract_size: Decimal::ONE,
                    settlement_asset: quote_asset.clone(),
                }),
            };
            let name_internal = InstrumentNameInternal::new_from_exchange_underlying(
                exchange,
                &base_asset.name_exchange,
                &quote_asset.name_exchange,
            );
            let name_exchange = InstrumentNameExchange::new(sym.as_str());

            instruments.push(Instrument::new(
                exchange,
                name_internal,
                name_exchange,
                Underlying::new(base_asset, quote_asset),
                InstrumentQuoteAsset::UnderlyingQuote,
                kind,
                None,
            ));
        }

        Ok(IndexedInstruments::new(instruments))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn test_select_trending_pairs_filters_and_ranks() {
        let cfg = ScannerConfig {
            enabled: true,
            interval_secs: 300,
            min_quote_volume_usdt: dec!(1_000_000),
            min_abs_price_change_pct: dec!(2.0),
            max_dynamic_pairs: 2,
            markets: vec![MarketKind::Spot, MarketKind::Futures],
            dynamic_strategies: vec!["trend_momentum".into()],
        };

        let tickers = vec![
            // Non-USDT ignored
            TickerSummary {
                symbol: "ETHBTC".into(),
                market: MarketKind::Spot,
                quote_volume_usdt: dec!(50_000_000),
                price_change_pct: dec!(10.0),
            },
            // Low volume ignored
            TickerSummary {
                symbol: "LOWVOLUSDT".into(),
                market: MarketKind::Spot,
                quote_volume_usdt: dec!(500_000),
                price_change_pct: dec!(15.0),
            },
            // Low price change ignored
            TickerSummary {
                symbol: "FLATUSDT".into(),
                market: MarketKind::Futures,
                quote_volume_usdt: dec!(50_000_000),
                price_change_pct: dec!(0.5),
            },
            // Valid #2
            TickerSummary {
                symbol: "SOLUSDT".into(),
                market: MarketKind::Futures,
                quote_volume_usdt: dec!(10_000_000),
                price_change_pct: dec!(-4.0),
            },
            // Valid #1 (highest score)
            TickerSummary {
                symbol: "PEPEUSDT".into(),
                market: MarketKind::Spot,
                quote_volume_usdt: dec!(20_000_000),
                price_change_pct: dec!(8.0),
            },
            // Valid #3 (truncated by max_dynamic_pairs = 2)
            TickerSummary {
                symbol: "DOGEUSDT".into(),
                market: MarketKind::Spot,
                quote_volume_usdt: dec!(2_000_000),
                price_change_pct: dec!(3.0),
            },
        ];

        let selected = select_trending_pairs(&tickers, &cfg);
        assert_eq!(selected.len(), 2);
        assert_eq!(selected[0].symbol, "PEPEUSDT");
        assert_eq!(selected[0].market, MarketKind::Spot);
        assert_eq!(selected[1].symbol, "SOLUSDT");
        assert_eq!(selected[1].market, MarketKind::Futures);
    }

    #[test]
    fn test_merge_universe_preserves_open_positions_and_deduplicates() {
        let static_pairs = vec![PairEntry {
            symbol: "BTCUSDT".into(),
            market: MarketKind::Spot,
            strategies: vec!["grid".into()],
        }];
        let open_positions = vec![PairEntry {
            symbol: "OLDTRENDUSDT".into(),
            market: MarketKind::Futures,
            strategies: vec!["trend_momentum".into()],
        }];
        let trending = vec![
            PairEntry {
                symbol: "BTCUSDT".into(),
                market: MarketKind::Spot,
                strategies: vec!["trend_momentum".into(), "grid".into()],
            },
            PairEntry {
                symbol: "SOLUSDT".into(),
                market: MarketKind::Futures,
                strategies: vec!["trend_momentum".into()],
            },
        ];

        let merged = merge_universe(&static_pairs, &open_positions, &trending);
        assert_eq!(merged.len(), 3);
        let btc = merged
            .iter()
            .find(|p| p.symbol == "BTCUSDT" && p.market == MarketKind::Spot)
            .unwrap();
        assert_eq!(btc.strategies, vec!["grid".to_string(), "trend_momentum".to_string()]);
        assert!(merged.iter().any(|p| p.symbol == "OLDTRENDUSDT"));
        assert!(merged.iter().any(|p| p.symbol == "SOLUSDT"));
    }
}
