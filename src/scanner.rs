use crate::config::{BotConfig, MarketKind, PairEntry, ScannerConfig};
use crate::market_data::Candle;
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
    config::{ConfigurationRestApi, ConfigurationWebsocketApi, ConfigurationWebsocketStreams},
    derivatives_trading_usds_futures::{
        DerivativesTradingUsdsFuturesRestApi, DerivativesTradingUsdsFuturesWsApi,
        DerivativesTradingUsdsFuturesWsStreams,
        rest_api::{
            KlineCandlestickDataIntervalEnum, KlineCandlestickDataItemInner,
            KlineCandlestickDataParams, Ticker24hrPriceChangeStatisticsParams,
            Ticker24hrPriceChangeStatisticsResponse,
        },
        websocket_api as futures_ws,
        websocket_streams as futures_ws_streams,
    },
    models::WebsocketStreamsConnectConfig,
    spot::{
        SpotRestApi, SpotWsApi,
        rest_api::{
            ExchangeInfoParams, KlinesIntervalEnum, KlinesItemInner, KlinesParams,
            MyFiltersResponseSymbolFiltersInner, Ticker24hrParams, Ticker24hrResponse,
        },
        websocket_api as spot_ws,
    },
};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::Arc;
use tokio::sync::{Mutex, mpsc};
use tracing::warn;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SymbolFilter {
    pub tick_size: Decimal,
    pub step_size: Decimal,
    pub min_notional: Decimal,
}

impl SymbolFilter {
    pub fn round_price(&self, price: Decimal) -> Decimal {
        if self.tick_size <= Decimal::ZERO {
            return price.round_dp(4);
        }
        ((price / self.tick_size).round() * self.tick_size).normalize()
    }

    pub fn floor_qty(&self, qty: Decimal) -> Decimal {
        if self.step_size <= Decimal::ZERO {
            return qty.round_dp(6);
        }
        ((qty / self.step_size).floor() * self.step_size).normalize()
    }
}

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
    spot_ws: Arc<Mutex<Option<spot_ws::WebsocketApi>>>,
    futures_ws: Arc<Mutex<Option<futures_ws::WebsocketApi>>>,
}

impl BinanceScanner {
    pub fn new(testnet: bool) -> Result<Self> {
        Ok(Self {
            testnet,
            spot_ws: Arc::new(Mutex::new(None)),
            futures_ws: Arc::new(Mutex::new(None)),
        })
    }

    async fn get_spot_ws(&self) -> Result<spot_ws::WebsocketApi> {
        let mut guard = self.spot_ws.lock().await;
        if let Some(conn) = guard.as_ref() {
            if conn.is_connected().await {
                return Ok(conn.clone());
            }
        }
        let conf = ConfigurationWebsocketApi::builder().build()?;
        let handle = if self.testnet {
            SpotWsApi::testnet(conf)
        } else {
            SpotWsApi::production(conf)
        };
        let conn = handle.connect().await?;
        *guard = Some(conn.clone());
        Ok(conn)
    }

    async fn get_futures_ws(&self) -> Result<futures_ws::WebsocketApi> {
        let mut guard = self.futures_ws.lock().await;
        if let Some(conn) = guard.as_ref() {
            if conn.is_connected().await {
                return Ok(conn.clone());
            }
        }
        let conf = ConfigurationWebsocketApi::builder().build()?;
        let handle = if self.testnet {
            DerivativesTradingUsdsFuturesWsApi::testnet(conf)
        } else {
            DerivativesTradingUsdsFuturesWsApi::production(conf)
        };
        let conn = handle.connect().await?;
        *guard = Some(conn.clone());
        Ok(conn)
    }

    async fn fetch_futures_tickers_ws(&self) -> Result<Vec<TickerSummary>> {
        let conf = ConfigurationWebsocketStreams::builder().build()?;
        let handle = if self.testnet {
            DerivativesTradingUsdsFuturesWsStreams::testnet(conf)
        } else {
            DerivativesTradingUsdsFuturesWsStreams::production(conf)
        };
        let client = handle
            .connect_with_config(WebsocketStreamsConnectConfig {
                streams: vec!["!ticker@arr".into()],
                mode: None,
            })
            .await?;
        let stream = client
            .all_market_tickers_streams(
                futures_ws_streams::AllMarketTickersStreamsParams::builder()
                    .id("1".to_string())
                    .build()?,
            )
            .await?;
        let (tx, mut rx) = mpsc::unbounded_channel();
        stream.on_message(move |items| {
            let parsed = parse_futures_ws_tickers(&items);
            if !parsed.is_empty() {
                let _ = tx.send(parsed);
            }
        });
        let res = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv()).await;
        let _ = client.disconnect().await;
        match res {
            Ok(Some(items)) => Ok(items),
            _ => anyhow::bail!("Futures WS !ticker@arr timed out"),
        }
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
            let mut ws_loaded = false;
            if let Ok(ws) = self.get_spot_ws().await {
                if let Ok(resp) = ws.ticker24hr(spot_ws::Ticker24hrParams::default()).await {
                    if let Ok(spot_ws::Ticker24hrResponse::Ticker24hrResponse2(body)) = resp.data()
                    {
                        for item in body.result.unwrap_or_default() {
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
                        ws_loaded = true;
                    }
                }
                if !ws_loaded {
                    warn!("Spot WS ticker24hr failed, falling back to REST");
                }
            }
            if !ws_loaded {
                let client = if self.testnet {
                    SpotRestApi::testnet(rest_conf.clone())
                } else {
                    SpotRestApi::production(rest_conf.clone())
                };
                match client.ticker24hr(Ticker24hrParams::default()).await {
                    Ok(resp) => match resp.data().await {
                        Ok(Ticker24hrResponse::Ticker24hrResponse2(items)) => {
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
                        Ok(_) => {}
                        Err(err) => warn!(?err, "failed to parse spot 24h tickers"),
                    },
                    Err(err) => warn!(?err, "failed to fetch spot 24h tickers"),
                }
            }
        }

        if cfg.scanner.markets.contains(&MarketKind::Futures) {
            let mut ws_loaded = false;
            match self.fetch_futures_tickers_ws().await {
                Ok(ws_tickers) if !ws_tickers.is_empty() => {
                    tickers.extend(ws_tickers);
                    ws_loaded = true;
                }
                Ok(_) => warn!("Futures WS !ticker@arr returned empty, falling back to REST"),
                Err(err) => warn!(?err, "Futures WS !ticker@arr failed, falling back to REST"),
            }
            if !ws_loaded {
                let client = if self.testnet {
                    DerivativesTradingUsdsFuturesRestApi::testnet(rest_conf)
                } else {
                    DerivativesTradingUsdsFuturesRestApi::production(rest_conf)
                };
                match client
                    .ticker24hr_price_change_statistics(
                        Ticker24hrPriceChangeStatisticsParams::default(),
                    )
                    .await
                {
                    Ok(resp) => match resp.data().await {
                        Ok(
                            Ticker24hrPriceChangeStatisticsResponse::Ticker24hrPriceChangeStatisticsResponse2(
                                items,
                            ),
                        ) => {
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
                        Ok(_) => {}
                        Err(err) => warn!(?err, "failed to parse futures 24h tickers"),
                    },
                    Err(err) => warn!(?err, "failed to fetch futures 24h tickers"),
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

    pub async fn fetch_symbol_filters(
        &self,
        universe: &[PairEntry],
    ) -> HashMap<(String, MarketKind), SymbolFilter> {
        let mut out = HashMap::new();
        let Ok(rest_conf) = ConfigurationRestApi::builder().build() else {
            return out;
        };

        let spot_wanted: HashSet<String> = universe
            .iter()
            .filter(|p| p.market == MarketKind::Spot)
            .map(|p| p.symbol.to_uppercase())
            .collect();
        if !spot_wanted.is_empty() {
            let mut ws_loaded = false;
            if let Ok(ws) = self.get_spot_ws().await {
                if let Ok(resp) = ws.exchange_info(spot_ws::ExchangeInfoParams::default()).await {
                    if let Ok(info) = resp.data() {
                        for sym_info in info.symbols.unwrap_or_default() {
                            let Some(sym) = sym_info.symbol.map(|s| s.to_uppercase()) else {
                                continue;
                            };
                            if !spot_wanted.contains(&sym) {
                                continue;
                            }
                            let mut filter = SymbolFilter {
                                tick_size: Decimal::ZERO,
                                step_size: Decimal::ZERO,
                                min_notional: Decimal::ZERO,
                            };
                            for f in sym_info.filters.unwrap_or_default() {
                                match f {
                                    spot_ws::SymbolFilters::PriceFilter(pf) => {
                                        if let Some(ts) = pf
                                            .tick_size
                                            .as_deref()
                                            .and_then(|s| Decimal::from_str(s).ok())
                                        {
                                            filter.tick_size = ts;
                                        }
                                    }
                                    spot_ws::SymbolFilters::LotSize(ls) => {
                                        if let Some(ss) = ls
                                            .step_size
                                            .as_deref()
                                            .and_then(|s| Decimal::from_str(s).ok())
                                        {
                                            filter.step_size = ss;
                                        }
                                    }
                                    spot_ws::SymbolFilters::MinNotional(mn) => {
                                        if let Some(v) = mn
                                            .min_notional
                                            .as_deref()
                                            .and_then(|s| Decimal::from_str(s).ok())
                                        {
                                            filter.min_notional = v;
                                        }
                                    }
                                    spot_ws::SymbolFilters::Notional(n) => {
                                        if let Some(v) = n
                                            .min_notional
                                            .as_deref()
                                            .and_then(|s| Decimal::from_str(s).ok())
                                        {
                                            filter.min_notional = v;
                                        }
                                    }
                                    _ => {}
                                }
                            }
                            out.insert((sym, MarketKind::Spot), filter);
                        }
                        ws_loaded = true;
                    }
                }
                if !ws_loaded {
                    warn!("Spot WS exchange_info failed, falling back to REST");
                }
            }
            if !ws_loaded {
                let client = if self.testnet {
                    SpotRestApi::testnet(rest_conf.clone())
                } else {
                    SpotRestApi::production(rest_conf.clone())
                };
                match client.exchange_info(ExchangeInfoParams::default()).await {
                    Ok(resp) => match resp.data().await {
                        Ok(info) => {
                            for sym_info in info.symbols.unwrap_or_default() {
                                let Some(sym) = sym_info.symbol.map(|s| s.to_uppercase()) else {
                                    continue;
                                };
                                if !spot_wanted.contains(&sym) {
                                    continue;
                                }
                                let mut filter = SymbolFilter {
                                    tick_size: Decimal::ZERO,
                                    step_size: Decimal::ZERO,
                                    min_notional: Decimal::ZERO,
                                };
                                for f in sym_info.filters.unwrap_or_default() {
                                    match f {
                                        MyFiltersResponseSymbolFiltersInner::PriceFilter(pf) => {
                                            if let Some(ts) = pf.tick_size.as_deref().and_then(|s| Decimal::from_str(s).ok()) {
                                                filter.tick_size = ts;
                                            }
                                        }
                                        MyFiltersResponseSymbolFiltersInner::LotSize(ls) => {
                                            if let Some(ss) = ls.step_size.as_deref().and_then(|s| Decimal::from_str(s).ok()) {
                                                filter.step_size = ss;
                                            }
                                        }
                                        MyFiltersResponseSymbolFiltersInner::MinNotional(mn) => {
                                            if let Some(v) = mn.min_notional.as_deref().and_then(|s| Decimal::from_str(s).ok()) {
                                                filter.min_notional = v;
                                            }
                                        }
                                        MyFiltersResponseSymbolFiltersInner::Notional(n) => {
                                            if let Some(v) = n.min_notional.as_deref().and_then(|s| Decimal::from_str(s).ok()) {
                                                filter.min_notional = v;
                                            }
                                        }
                                        _ => {}
                                    }
                                }
                                out.insert((sym, MarketKind::Spot), filter);
                            }
                        }
                        Err(err) => warn!(?err, "failed to parse spot exchange_info"),
                    },
                    Err(err) => warn!(?err, "failed to fetch spot exchange_info"),
                }
            }
        }

        let fut_wanted: HashSet<String> = universe
            .iter()
            .filter(|p| p.market == MarketKind::Futures)
            .map(|p| p.symbol.to_uppercase())
            .collect();
        if !fut_wanted.is_empty() {
            let client = if self.testnet {
                DerivativesTradingUsdsFuturesRestApi::testnet(rest_conf)
            } else {
                DerivativesTradingUsdsFuturesRestApi::production(rest_conf)
            };
            match client.exchange_information().await {
                Ok(resp) => match resp.data().await {
                    Ok(info) => {
                        for sym_info in info.symbols.unwrap_or_default() {
                            let Some(sym) = sym_info.symbol.map(|s| s.to_uppercase()) else {
                                continue;
                            };
                            if !fut_wanted.contains(&sym) {
                                continue;
                            }
                            let mut filter = SymbolFilter {
                                tick_size: Decimal::ZERO,
                                step_size: Decimal::ZERO,
                                min_notional: Decimal::ZERO,
                            };
                            for f in sym_info.filters.unwrap_or_default() {
                                match f.filter_type.as_deref() {
                                    Some("PRICE_FILTER") => {
                                        if let Some(ts) = f.tick_size.as_deref().and_then(|s| Decimal::from_str(s).ok()) {
                                            filter.tick_size = ts;
                                        }
                                    }
                                    Some("LOT_SIZE") => {
                                        if let Some(ss) = f.step_size.as_deref().and_then(|s| Decimal::from_str(s).ok()) {
                                            filter.step_size = ss;
                                        }
                                    }
                                    Some("MIN_NOTIONAL") => {
                                        if let Some(v) = f.notional.as_deref().and_then(|s| Decimal::from_str(s).ok()) {
                                            filter.min_notional = v;
                                        }
                                    }
                                    _ => {}
                                }
                            }
                            out.insert((sym, MarketKind::Futures), filter);
                        }
                    }
                    Err(err) => warn!(?err, "failed to parse futures exchange_information"),
                },
                Err(err) => warn!(?err, "failed to fetch futures exchange_information"),
            }
        }

        out
    }

    pub async fn fetch_recent_klines(
        &self,
        symbol: &str,
        market: MarketKind,
        interval_secs: u64,
        limit: i32,
    ) -> Vec<Candle> {
        let Ok(rest_conf) = ConfigurationRestApi::builder().build() else {
            return Vec::new();
        };
        let sym = symbol.to_uppercase();

        match market {
            MarketKind::Spot => {
                if let Ok(ws) = self.get_spot_ws().await {
                    let ws_interval = if interval_secs >= 3600 {
                        spot_ws::KlinesIntervalEnum::Interval1h
                    } else if interval_secs >= 900 {
                        spot_ws::KlinesIntervalEnum::Interval15m
                    } else if interval_secs >= 300 {
                        spot_ws::KlinesIntervalEnum::Interval5m
                    } else {
                        spot_ws::KlinesIntervalEnum::Interval1m
                    };
                    if let Ok(params) = spot_ws::KlinesParams::builder(sym.clone(), ws_interval)
                        .limit(limit)
                        .build()
                    {
                        if let Ok(resp) = ws.klines(params).await {
                            if let Ok(rows) = resp.data() {
                                return rows
                                    .into_iter()
                                    .filter_map(|row| parse_spot_ws_kline(&row))
                                    .collect();
                            }
                        }
                    }
                    warn!(symbol = %sym, "Spot WS klines failed, falling back to REST");
                }
                let interval = if interval_secs >= 3600 {
                    KlinesIntervalEnum::Interval1h
                } else if interval_secs >= 900 {
                    KlinesIntervalEnum::Interval15m
                } else if interval_secs >= 300 {
                    KlinesIntervalEnum::Interval5m
                } else {
                    KlinesIntervalEnum::Interval1m
                };
                let client = if self.testnet {
                    SpotRestApi::testnet(rest_conf)
                } else {
                    SpotRestApi::production(rest_conf)
                };
                let Ok(params) = KlinesParams::builder(sym, interval).limit(limit).build() else {
                    return Vec::new();
                };
                match client.klines(params).await {
                    Ok(resp) => match resp.data().await {
                        Ok(rows) => rows
                            .into_iter()
                            .filter_map(|row| parse_spot_kline(&row))
                            .collect(),
                        Err(err) => {
                            warn!(?err, "failed to parse spot klines");
                            Vec::new()
                        }
                    },
                    Err(err) => {
                        warn!(?err, "failed to fetch spot klines");
                        Vec::new()
                    }
                }
            }
            MarketKind::Futures => {
                let interval = if interval_secs >= 3600 {
                    KlineCandlestickDataIntervalEnum::Interval1h
                } else if interval_secs >= 900 {
                    KlineCandlestickDataIntervalEnum::Interval15m
                } else if interval_secs >= 300 {
                    KlineCandlestickDataIntervalEnum::Interval5m
                } else {
                    KlineCandlestickDataIntervalEnum::Interval1m
                };
                let client = if self.testnet {
                    DerivativesTradingUsdsFuturesRestApi::testnet(rest_conf)
                } else {
                    DerivativesTradingUsdsFuturesRestApi::production(rest_conf)
                };
                let Ok(params) = KlineCandlestickDataParams::builder(sym.clone(), interval)
                    .limit(i64::from(limit))
                    .build()
                else {
                    return Vec::new();
                };
                let rest_candles = match client.kline_candlestick_data(params).await {
                    Ok(resp) => match resp.data().await {
                        Ok(rows) => rows
                            .into_iter()
                            .filter_map(|row| parse_futures_kline(&row))
                            .collect(),
                        Err(err) => {
                            warn!(?err, "failed to parse futures klines");
                            Vec::new()
                        }
                    },
                    Err(err) => {
                        warn!(?err, "failed to fetch futures klines");
                        Vec::new()
                    }
                };
                if !rest_candles.is_empty() {
                    return rest_candles;
                }
                if let Ok(ws) = self.get_futures_ws().await {
                    if let Ok(params) = futures_ws::SymbolPriceTickerParams::builder()
                        .symbol(sym)
                        .build()
                    {
                        if let Ok(resp) = ws.symbol_price_ticker(params).await {
                            if let Ok(futures_ws::SymbolPriceTickerResponse::SymbolPriceTickerResponse1(body)) =
                                resp.data()
                            {
                                if let Some(res) = body.result {
                                    if let Some(price) = res
                                        .price
                                        .as_deref()
                                        .and_then(|s| Decimal::from_str(s).ok())
                                    {
                                        let open_time = res
                                            .time
                                            .and_then(DateTime::from_timestamp_millis)
                                            .unwrap_or_else(Utc::now);
                                        return vec![Candle {
                                            open_time,
                                            open: price,
                                            high: price,
                                            low: price,
                                            close: price,
                                            volume: Decimal::ZERO,
                                        }];
                                    }
                                }
                            }
                        }
                    }
                }
                Vec::new()
            }
        }
    }
}

fn parse_futures_ws_tickers(
    items: &[futures_ws_streams::AllMarketTickersStreamsResponseInner],
) -> Vec<TickerSummary> {
    let mut out = Vec::new();
    for item in items {
        if item.st.unwrap_or(1) != 1 {
            continue;
        }
        if let (Some(sym), Some(vol_s), Some(chg_s)) = (
            item.s.as_deref(),
            item.q.as_deref(),
            item.p_uppercase.as_deref(),
        ) {
            if let (Ok(vol), Ok(chg)) = (Decimal::from_str(vol_s), Decimal::from_str(chg_s)) {
                out.push(TickerSummary {
                    symbol: sym.to_string(),
                    market: MarketKind::Futures,
                    quote_volume_usdt: vol,
                    price_change_pct: chg,
                });
            }
        }
    }
    out
}

fn parse_spot_kline(row: &[KlinesItemInner]) -> Option<Candle> {
    let open_ms = match row.first()? {
        KlinesItemInner::Integer(ms) => *ms,
        _ => return None,
    };
    let dec_at = |idx: usize| -> Option<Decimal> {
        match row.get(idx)? {
            KlinesItemInner::String(s) => Decimal::from_str(s).ok(),
            _ => None,
        }
    };
    Some(Candle {
        open_time: DateTime::from_timestamp_millis(open_ms)?,
        open: dec_at(1)?,
        high: dec_at(2)?,
        low: dec_at(3)?,
        close: dec_at(4)?,
        volume: dec_at(5)?,
    })
}

fn parse_spot_ws_kline(row: &[spot_ws::KlinesResponseResultInnerInner]) -> Option<Candle> {
    let open_ms = match row.first()? {
        spot_ws::KlinesResponseResultInnerInner::Integer(ms) => *ms,
        _ => return None,
    };
    let dec_at = |idx: usize| -> Option<Decimal> {
        match row.get(idx)? {
            spot_ws::KlinesResponseResultInnerInner::String(s) => Decimal::from_str(s).ok(),
            _ => None,
        }
    };
    Some(Candle {
        open_time: DateTime::from_timestamp_millis(open_ms)?,
        open: dec_at(1)?,
        high: dec_at(2)?,
        low: dec_at(3)?,
        close: dec_at(4)?,
        volume: dec_at(5)?,
    })
}

fn parse_futures_kline(row: &[KlineCandlestickDataItemInner]) -> Option<Candle> {
    let open_ms = match row.first()? {
        KlineCandlestickDataItemInner::Integer(ms) => *ms,
        _ => return None,
    };
    let dec_at = |idx: usize| -> Option<Decimal> {
        match row.get(idx)? {
            KlineCandlestickDataItemInner::String(s) => Decimal::from_str(s).ok(),
            _ => None,
        }
    };
    Some(Candle {
        open_time: DateTime::from_timestamp_millis(open_ms)?,
        open: dec_at(1)?,
        high: dec_at(2)?,
        low: dec_at(3)?,
        close: dec_at(4)?,
        volume: dec_at(5)?,
    })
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

    #[test]
    fn test_symbol_filter_rounds_price_and_floors_qty() {
        let filter = SymbolFilter {
            tick_size: dec!(0.01),
            step_size: dec!(0.001),
            min_notional: dec!(10),
        };
        assert_eq!(filter.round_price(dec!(123.456)), dec!(123.46));
        assert_eq!(filter.floor_qty(dec!(1.2349)), dec!(1.234));
    }

    #[test]
    fn test_parse_futures_ws_tickers_filters_um_only() {
        let items = vec![
            futures_ws_streams::AllMarketTickersStreamsResponseInner {
                s: Some("BTCUSDT".into()),
                q: Some("50000000".into()),
                p_uppercase: Some("3.5".into()),
                st: Some(1),
                ..Default::default()
            },
            futures_ws_streams::AllMarketTickersStreamsResponseInner {
                s: Some("BTCUSD_PERP".into()),
                q: Some("10000000".into()),
                p_uppercase: Some("2.0".into()),
                st: Some(2),
                ..Default::default()
            },
        ];
        let parsed = parse_futures_ws_tickers(&items);
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].symbol, "BTCUSDT");
        assert_eq!(parsed[0].market, MarketKind::Futures);
        assert_eq!(parsed[0].quote_volume_usdt, dec!(50000000));
        assert_eq!(parsed[0].price_change_pct, dec!(3.5));
    }
}
