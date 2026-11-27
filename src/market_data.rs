use barter::engine::{
    Processor,
    state::{
        instrument::data::{DefaultInstrumentMarketData, InstrumentDataState},
        order::in_flight_recorder::InFlightRequestRecorder,
    },
};
use barter_data::event::{DataKind, MarketEvent};
use barter_execution::{
    AccountEvent,
    order::request::{OrderRequestCancel, OrderRequestOpen},
};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::collections::VecDeque;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candle {
    pub open_time: DateTime<Utc>,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: Decimal,
}

pub const MAX_CANDLE_HISTORY: usize = 200;

type IndicatorCache = (u64, Vec<(u8, usize, Option<Decimal>)>);

#[derive(Debug)]
pub struct CandleAggregator {
    interval_secs: u64,
    max_candles: usize,
    candles: VecDeque<Candle>,
    last_update_time: Option<DateTime<Utc>>,
    version: u64,
    indicator_cache: std::sync::Mutex<IndicatorCache>,
}

impl Clone for CandleAggregator {
    fn clone(&self) -> Self {
        let cached = self.indicator_cache.lock().unwrap().clone();
        Self {
            interval_secs: self.interval_secs,
            max_candles: self.max_candles,
            candles: self.candles.clone(),
            last_update_time: self.last_update_time,
            version: self.version,
            indicator_cache: std::sync::Mutex::new(cached),
        }
    }
}

impl CandleAggregator {
    pub fn new(interval_secs: u64, max_candles: usize) -> Self {
        Self {
            interval_secs: interval_secs.max(1),
            max_candles: max_candles.max(1),
            candles: VecDeque::new(),
            last_update_time: None,
            version: 0,
            indicator_cache: std::sync::Mutex::new((0, Vec::new())),
        }
    }

    pub fn update(&mut self, ts: DateTime<Utc>, price: Decimal, amount: Decimal) {
        if price <= Decimal::ZERO || amount < Decimal::ZERO {
            return;
        }
        if self.last_update_time.is_none_or(|prev| ts >= prev) {
            self.last_update_time = Some(ts);
        }
        let secs = self.interval_secs as i64;
        let bucket_ts = ts.timestamp() - ts.timestamp().rem_euclid(secs);
        let open_time = DateTime::from_timestamp(bucket_ts, 0).unwrap_or(ts);

        match self.candles.back_mut() {
            Some(last) if last.open_time == open_time => {
                if price > last.high {
                    last.high = price;
                }
                if price < last.low {
                    last.low = price;
                }
                last.close = price;
                last.volume += amount;
                self.version += 1;
            }
            Some(last) if open_time < last.open_time => {
                // Ignore out-of-order stale trade
            }
            _ => {
                if self.candles.len() >= self.max_candles {
                    self.candles.pop_front();
                }
                self.candles.push_back(Candle {
                    open_time,
                    open: price,
                    high: price,
                    low: price,
                    close: price,
                    volume: amount,
                });
                self.version += 1;
            }
        }
    }

    pub fn candles(&self) -> &VecDeque<Candle> {
        &self.candles
    }

    pub fn push_candle(&mut self, candle: Candle) {
        if let Some(last) = self.candles.back()
            && candle.open_time <= last.open_time
        {
            return;
        }
        if self.candles.len() >= self.max_candles {
            self.candles.pop_front();
        }
        if self.last_update_time.is_none_or(|prev| candle.open_time >= prev) {
            self.last_update_time = Some(candle.open_time);
        }
        self.candles.push_back(candle);
        self.version += 1;
    }

    pub fn last_update_time(&self) -> Option<DateTime<Utc>> {
        self.last_update_time
    }

    pub fn last_price(&self) -> Option<Decimal> {
        self.candles.back().map(|c| c.close)
    }

    fn cached_or_compute(
        &self,
        kind: u8,
        period: usize,
        compute: impl FnOnce() -> Option<Decimal>,
    ) -> Option<Decimal> {
        {
            let guard = self.indicator_cache.lock().unwrap();
            if guard.0 == self.version
                && let Some((_, _, val)) = guard.1.iter().find(|(k, p, _)| *k == kind && *p == period)
            {
                return *val;
            }
        }
        let val = compute();
        let mut guard = self.indicator_cache.lock().unwrap();
        if guard.0 != self.version {
            guard.0 = self.version;
            guard.1.clear();
        }
        guard.1.push((kind, period, val));
        val
    }

    pub fn ema(&self, period: usize) -> Option<Decimal> {
        self.cached_or_compute(0, period, || {
            if period == 0 || self.candles.len() < period {
                return None;
            }
            let k = Decimal::TWO / Decimal::from(period + 1);
            let one_minus_k = Decimal::ONE - k;

            let mut iter = self.candles.iter();
            let mut sum = Decimal::ZERO;
            for _ in 0..period {
                sum += iter.next()?.close;
            }
            let mut ema = sum / Decimal::from(period);
            for candle in iter {
                ema = candle.close * k + ema * one_minus_k;
            }
            Some(ema)
        })
    }

    pub fn rsi(&self, period: usize) -> Option<Decimal> {
        self.cached_or_compute(1, period, || {
            if period == 0 || self.candles.len() <= period {
                return None;
            }
            let mut iter = self.candles.iter();
            let mut prev = iter.next()?.close;
            let mut avg_gain = Decimal::ZERO;
            let mut avg_loss = Decimal::ZERO;

            for _ in 0..period {
                let curr = iter.next()?.close;
                let diff = curr - prev;
                if diff > Decimal::ZERO {
                    avg_gain += diff;
                } else {
                    avg_loss += -diff;
                }
                prev = curr;
            }
            let p = Decimal::from(period);
            avg_gain /= p;
            avg_loss /= p;

            let p_minus_1 = Decimal::from(period - 1);
            for candle in iter {
                let diff = candle.close - prev;
                let (gain, loss) = if diff > Decimal::ZERO {
                    (diff, Decimal::ZERO)
                } else {
                    (Decimal::ZERO, -diff)
                };
                avg_gain = (avg_gain * p_minus_1 + gain) / p;
                avg_loss = (avg_loss * p_minus_1 + loss) / p;
                prev = candle.close;
            }

            if avg_loss.is_zero() {
                return Some(if avg_gain.is_zero() {
                    Decimal::from(50)
                } else {
                    Decimal::from(100)
                });
            }
            let rs = avg_gain / avg_loss;
            Some(Decimal::from(100) - (Decimal::from(100) / (Decimal::ONE + rs)))
        })
    }
}

#[derive(Debug, Clone)]
pub struct BotInstrumentData {
    pub market: DefaultInstrumentMarketData,
    pub candles: CandleAggregator,
}

impl BotInstrumentData {
    pub fn new(interval_secs: u64) -> Self {
        Self {
            market: DefaultInstrumentMarketData::default(),
            candles: CandleAggregator::new(interval_secs, MAX_CANDLE_HISTORY),
        }
    }
}

impl Default for BotInstrumentData {
    fn default() -> Self {
        Self::new(60)
    }
}

impl InstrumentDataState for BotInstrumentData {
    type MarketEventKind = DataKind;

    fn price(&self) -> Option<Decimal> {
        self.market.price().or_else(|| self.candles.last_price())
    }
}

impl<InstrumentKey> Processor<&MarketEvent<InstrumentKey, DataKind>> for BotInstrumentData {
    type Audit = ();

    fn process(&mut self, event: &MarketEvent<InstrumentKey, DataKind>) -> Self::Audit {
        self.market.process(event);
        if let DataKind::Trade(trade) = &event.kind
            && let (Some(price), Some(amount)) = (
                Decimal::try_from(trade.price).ok(),
                Decimal::try_from(trade.amount).ok(),
            )
        {
            self.candles.update(event.time_exchange, price, amount);
        }
    }
}

impl<ExchangeKey, AssetKey, InstrumentKey>
    Processor<&AccountEvent<ExchangeKey, AssetKey, InstrumentKey>> for BotInstrumentData
{
    type Audit = ();

    fn process(&mut self, event: &AccountEvent<ExchangeKey, AssetKey, InstrumentKey>) -> Self::Audit {
        self.market.process(event);
    }
}

impl<ExchangeKey, InstrumentKey> InFlightRequestRecorder<ExchangeKey, InstrumentKey>
    for BotInstrumentData
{
    fn record_in_flight_cancel(&mut self, request: &OrderRequestCancel<ExchangeKey, InstrumentKey>) {
        self.market.record_in_flight_cancel(request);
    }

    fn record_in_flight_open(&mut self, request: &OrderRequestOpen<ExchangeKey, InstrumentKey>) {
        self.market.record_in_flight_open(request);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use rust_decimal_macros::dec;

    #[test]
    fn test_candle_aggregator_buckets_by_interval() {
        let mut agg = CandleAggregator::new(60, 200);
        let t0 = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 5).unwrap();
        let t1 = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 30).unwrap();
        let t2 = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 55).unwrap();
        let t3 = Utc.with_ymd_and_hms(2026, 1, 1, 0, 1, 10).unwrap();

        agg.update(t0, dec!(100), dec!(1));
        agg.update(t1, dec!(110), dec!(2));
        agg.update(t2, dec!(95), dec!(1.5));
        agg.update(t3, dec!(105), dec!(3));

        assert_eq!(agg.candles().len(), 2);
        let c0 = &agg.candles()[0];
        assert_eq!(c0.open, dec!(100));
        assert_eq!(c0.high, dec!(110));
        assert_eq!(c0.low, dec!(95));
        assert_eq!(c0.close, dec!(95));
        assert_eq!(c0.volume, dec!(4.5));
        assert_eq!(agg.last_price(), Some(dec!(105)));
    }

    #[test]
    fn test_candle_aggregator_ignores_non_positive_price() {
        let mut agg = CandleAggregator::new(60, 200);
        let t0 = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 5).unwrap();
        agg.update(t0, dec!(0), dec!(1));
        agg.update(t0, dec!(-10), dec!(1));
        assert!(agg.candles().is_empty());
        assert_eq!(agg.last_price(), None);
    }

    #[test]
    fn test_ema_and_rsi_return_none_before_warmup_and_valid_after() {
        let mut agg = CandleAggregator::new(60, 200);
        assert_eq!(agg.ema(9), None);
        assert_eq!(agg.rsi(14), None);

        let base = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        for i in 0..25 {
            let ts = base + chrono::Duration::seconds(i * 60);
            let price = Decimal::from(100 + i);
            agg.update(ts, price, dec!(1));
        }

        let ema = agg.ema(9).expect("ema should be Some after warmup");
        let rsi = agg.rsi(14).expect("rsi should be Some after warmup");
        assert!(ema > dec!(100));
        assert!(rsi >= dec!(0) && rsi <= dec!(100));

        // Cached calls return identical values and invalidate on new trade
        assert_eq!(agg.ema(9), Some(ema));
        assert_eq!(agg.rsi(14), Some(rsi));
        agg.update(base + chrono::Duration::seconds(25 * 60), dec!(200), dec!(1));
        assert_ne!(agg.ema(9), Some(ema));
    }
}
