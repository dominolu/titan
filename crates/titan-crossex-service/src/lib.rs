//! In-process CrossEx market analysis owned by Titan's TradingRuntime.
//!
//! The service consumes the existing market ABI, keeps only bounded BBO and rolling-statistics
//! state, and publishes versioned analysis facts. It has no account or execution dependency.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use titan_core_types::{
    CoreError, EventHandler, EventPublishMetadata, EventPublisher, EventQos, EventView,
    TraceContext,
};
use titan_domain_types::DecimalUnit;
use titan_event_engine::{
    EventEngineHandle, PrimaryAsyncLaneConfig, PrimaryAsyncLaneHandle, PrimaryLaneToken,
    PrimarySubscriptionSpec, SubscriberHealthSnapshot, SubscriberRuntimeMode, SubscriberState,
};
use titan_market_service::{
    BBO_EVENT, DepthItemV1, MARKET_EVENT_SCHEMA_VERSION, MarketAdminService, MarketBatchHeaderV1,
    MarketDataKind, MarketInstrumentBinding, MarketService, MarketServiceCore,
    MarketSourceDefinition, MarketSourceHandle, MarketSubscription, STREAM_INVALIDATED_EVENT,
    STREAM_STATE_CHANGED_EVENT,
};

pub const OPPORTUNITY_EVENT: &str = "titan.crossex.Opportunity";
pub const OPPORTUNITY_SCHEMA_VERSION: u32 = 1;
pub const ANALYSIS_VERSION: u32 = 1;
const EVENT_TYPES: [&str; 3] = [
    BBO_EVENT,
    STREAM_STATE_CHANGED_EVENT,
    STREAM_INVALIDATED_EVENT,
];
const NS_PER_MS: i64 = 1_000_000;
const NS_PER_SECOND: i64 = 1_000_000_000;
const MIN_LANE_CAPACITY: usize = 128;
const MAX_SAMPLE_CAPACITY: usize = 1_000_000;
const MAX_IDENTITY_BYTES: usize = 128;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum ProductKind {
    LinearPerpetual,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CrossExMarketData {
    Bbo,
    Depth,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CrossExInstrumentIdentity {
    pub source_key: Arc<str>,
    pub asset_id: u32,
    pub economic_asset_key: Arc<str>,
    pub product_kind: ProductKind,
}

/// Explicit universe and bounded-analysis configuration.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CrossExServiceConfig {
    pub enabled: bool,
    pub market_sources: Vec<Arc<str>>,
    pub product_kinds: Vec<ProductKind>,
    pub market_data: Vec<CrossExMarketData>,
    pub instruments: Vec<CrossExInstrumentIdentity>,
    pub max_quote_age_ms: u64,
    pub max_cross_leg_skew_ms: u64,
    pub minimum_samples: usize,
    pub sample_interval_ms: u64,
    pub lookback_seconds: u64,
    pub max_pairs_per_asset: usize,
    /// Maximum number of directional pair states. Each unordered pair uses two states.
    pub max_total_pairs: usize,
    pub max_total_samples: usize,
    pub lane_capacity: usize,
}

impl Default for CrossExServiceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            market_sources: Vec::new(),
            product_kinds: Vec::new(),
            market_data: vec![CrossExMarketData::Bbo],
            instruments: Vec::new(),
            max_quote_age_ms: 250,
            max_cross_leg_skew_ms: 100,
            minimum_samples: 120,
            sample_interval_ms: 1_000,
            lookback_seconds: 3_600,
            max_pairs_per_asset: 16,
            max_total_pairs: 100_000,
            max_total_samples: 5_000_000,
            lane_capacity: 8_192,
        }
    }
}

impl CrossExServiceConfig {
    pub fn validate(&self) -> Result<(), CrossExServiceError> {
        if !self.enabled {
            return Ok(());
        }
        if self.market_sources.is_empty()
            || self.product_kinds.is_empty()
            || self.market_data.is_empty()
            || self.instruments.is_empty()
        {
            return Err(CrossExServiceError::InvalidConfig(
                "enabled service requires sources, product kinds, data kinds, and explicit instrument identities".into(),
            ));
        }
        if self
            .market_sources
            .iter()
            .any(|value| !valid_identifier(value))
            || self.market_sources.iter().collect::<BTreeSet<_>>().len()
                != self.market_sources.len()
        {
            return Err(CrossExServiceError::InvalidConfig(
                "market_sources must contain unique non-empty source_key values".into(),
            ));
        }
        if self.product_kinds.iter().collect::<BTreeSet<_>>().len() != self.product_kinds.len()
            || self.market_data.iter().collect::<BTreeSet<_>>().len() != self.market_data.len()
        {
            return Err(CrossExServiceError::InvalidConfig(
                "product_kinds and market_data cannot contain duplicates".into(),
            ));
        }
        if self.market_data.len() != 1 || self.market_data[0] != CrossExMarketData::Bbo {
            return Err(CrossExServiceError::UnsupportedDataKind(
                "this release supports BBO-only input; depth analysis is not implemented".into(),
            ));
        }
        if self.max_quote_age_ms == 0
            || self.max_quote_age_ms > (i64::MAX / NS_PER_MS) as u64
            || self.max_cross_leg_skew_ms == 0
            || self.max_cross_leg_skew_ms > (i64::MAX / NS_PER_MS) as u64
            || self.sample_interval_ms == 0
            || self.sample_interval_ms > (i64::MAX / NS_PER_MS) as u64
            || self.lookback_seconds == 0
            || self.max_pairs_per_asset == 0
            || self.max_total_pairs == 0
            || self.max_total_samples == 0
            || self.lane_capacity < MIN_LANE_CAPACITY
            || self.minimum_samples == 0
        {
            return Err(CrossExServiceError::InvalidConfig(
                "age, sample, pair, memory, and lane limits must be positive".into(),
            ));
        }
        if self.minimum_samples > self.sample_capacity()? {
            return Err(CrossExServiceError::InvalidConfig(
                "minimum_samples exceeds the configured rolling lookback capacity".into(),
            ));
        }
        if self.instruments.iter().any(|profile| {
            !valid_identifier(&profile.source_key) || !valid_identifier(&profile.economic_asset_key)
        }) {
            return Err(CrossExServiceError::InvalidConfig(
                "instrument source_key and economic_asset_key must be non-empty".into(),
            ));
        }
        let mut seen = BTreeSet::new();
        if self
            .instruments
            .iter()
            .any(|profile| !seen.insert((profile.source_key.clone(), profile.asset_id)))
        {
            return Err(CrossExServiceError::InvalidConfig(
                "each (source_key, asset_id) identity must be unique".into(),
            ));
        }
        Ok(())
    }

    pub fn validate_market_sources(
        &self,
        sources: &[MarketSourceDefinition],
    ) -> Result<(), CrossExServiceError> {
        self.validate()?;
        if !self.enabled {
            return Ok(());
        }
        let selected: BTreeSet<Arc<str>> = self.market_sources.iter().cloned().collect();
        if self
            .instruments
            .iter()
            .any(|identity| !selected.contains(&identity.source_key))
        {
            return Err(CrossExServiceError::InvalidConfig(
                "instrument identities may only reference selected market_sources".into(),
            ));
        }
        let mut found_sources = BTreeSet::new();
        let mut selected_instruments = 0;
        for source in sources
            .iter()
            .filter(|source| selected.contains(&source.source_key))
        {
            found_sources.insert(source.source_key.clone());
            if !source.enabled {
                return Err(CrossExServiceError::UnknownSource(
                    source.source_key.to_string(),
                ));
            }
            for binding in source.instruments.iter() {
                let identity = self
                    .instruments
                    .iter()
                    .find(|identity| {
                        identity.source_key == source.source_key
                            && identity.asset_id == binding.asset_id.0
                    })
                    .ok_or_else(|| {
                        CrossExServiceError::Identity(format!(
                            "missing economic identity for {} asset {}",
                            source.source_key, binding.asset_id.0
                        ))
                    })?;
                if self.product_kinds.contains(&identity.product_kind) {
                    validate_binding(binding, &identity.economic_asset_key)?;
                    if binding
                        .linear_quote_currency
                        .as_ref()
                        .is_none_or(|currency| !valid_identifier(currency))
                    {
                        return Err(CrossExServiceError::InvalidInstrument(format!(
                            "{} asset {} has no linear quote currency",
                            source.source_key, binding.asset_id.0
                        )));
                    }
                    selected_instruments += 1;
                }
            }
            for identity in self
                .instruments
                .iter()
                .filter(|identity| identity.source_key == source.source_key)
            {
                if !source
                    .instruments
                    .iter()
                    .any(|binding| binding.asset_id.0 == identity.asset_id)
                {
                    return Err(CrossExServiceError::Identity(format!(
                        "profile {} asset {} does not exist in its market source",
                        identity.source_key, identity.asset_id
                    )));
                }
            }
        }
        for source_key in &self.market_sources {
            if !found_sources.contains(source_key) {
                return Err(CrossExServiceError::UnknownSource(source_key.to_string()));
            }
        }
        if selected_instruments == 0 {
            return Err(CrossExServiceError::InvalidConfig(
                "configured selectors produce an empty instrument universe".into(),
            ));
        }
        Ok(())
    }

    fn sample_capacity(&self) -> Result<usize, CrossExServiceError> {
        let lookback_ms = self
            .lookback_seconds
            .checked_mul(1_000)
            .ok_or_else(|| CrossExServiceError::InvalidConfig("lookback is too large".into()))?;
        let capacity = lookback_ms
            .checked_div(self.sample_interval_ms)
            .and_then(|value| value.checked_add(1))
            .ok_or_else(|| CrossExServiceError::InvalidConfig("sample capacity overflow".into()))?;
        let capacity = usize::try_from(capacity)
            .map_err(|_| CrossExServiceError::InvalidConfig("sample capacity overflow".into()))?;
        if capacity > MAX_SAMPLE_CAPACITY {
            return Err(CrossExServiceError::InvalidConfig(format!(
                "rolling sample capacity {capacity} exceeds the hard limit {MAX_SAMPLE_CAPACITY}"
            )));
        }
        Ok(capacity)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum CrossExServiceState {
    #[default]
    Stopped,
    Running,
    Failed,
}

#[derive(Clone, Debug)]
pub struct CrossExServiceSnapshot {
    pub state: CrossExServiceState,
    pub subscribed_instruments: usize,
    pub received_market_events: u64,
    pub malformed_events: u64,
    pub duplicate_events: u64,
    pub publish_failures: u64,
    pub valid_quotes: usize,
    pub total_pairs: usize,
    pub valid_opportunities: usize,
    pub warming_opportunities: usize,
    pub invalidated_opportunities: usize,
    pub quote_health: Arc<[QuoteHealthSnapshot]>,
    pub config_digest: Arc<str>,
    pub last_publish_error: Option<Arc<str>>,
    pub lane_health: Option<SubscriberHealthSnapshot>,
}

#[derive(Clone, Debug)]
pub struct QuoteHealthSnapshot {
    pub source_key: Arc<str>,
    pub asset_id: u32,
    pub valid: bool,
    pub reason: Option<Arc<str>>,
    pub quote_age_ms: Option<u64>,
    pub exchange_ts_ns: i64,
    pub receive_ts_ns: i64,
    pub source_epoch: u64,
    pub source_sequence: u64,
}

#[derive(Debug, Error)]
pub enum CrossExServiceError {
    #[error("invalid CrossEx configuration: {0}")]
    InvalidConfig(String),
    #[error("unsupported CrossEx market data: {0}")]
    UnsupportedDataKind(String),
    #[error("CrossEx universe contains no comparable cross-source pairs")]
    NoComparablePairs,
    #[error("CrossEx source {0} is missing or disabled")]
    UnknownSource(String),
    #[error("CrossEx source {0} is not running")]
    SourceNotRunning(String),
    #[error("CrossEx instrument identity is missing or conflicts: {0}")]
    Identity(String),
    #[error("CrossEx instrument units are not comparable: {0}")]
    InvalidInstrument(String),
    #[error("market service operation failed: {0}")]
    Market(String),
    #[error("event engine operation failed: {0}")]
    Event(String),
    #[error("CrossEx opportunity publisher failed: {0}")]
    Publisher(String),
    #[error("CrossEx service shutdown failed: {0}")]
    Shutdown(String),
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct LegKey {
    source_id: u32,
    asset_id: u32,
}

#[derive(Clone, Debug)]
struct LegProfile {
    source_key: Arc<str>,
    source_id: u32,
    source_definition_version: u64,
    handle: MarketSourceHandle,
    binding: MarketInstrumentBinding,
    price_tick_as_f64: f64,
    base_per_lot_as_f64: f64,
    economic_asset_key: Arc<str>,
    product_kind: ProductKind,
    quote_currency: Arc<str>,
}

#[derive(Clone, Copy, Debug, Default)]
struct BboState {
    valid: bool,
    bid_ticks: i64,
    ask_ticks: i64,
    bid_lots: i64,
    ask_lots: i64,
    bid_price: f64,
    ask_price: f64,
    bid_base_qty: f64,
    ask_base_qty: f64,
    exchange_ts: i64,
    receive_ts: i64,
    source_epoch: u64,
    source_sequence: u64,
}

struct LegState {
    profile: LegProfile,
    bbo: BboState,
    last_sequence: u64,
    quality_reason: Option<Arc<str>>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OpportunityStatus {
    Warming,
    Valid,
    Invalidated,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[repr(u8)]
enum Direction {
    LongA,
    LongB,
}

struct PairState {
    a: usize,
    b: usize,
    direction: Direction,
    opportunity_key: Arc<str>,
    stats: RollingStats,
    last_sample_bucket: Option<i64>,
    last_processed_timestamp: Option<i64>,
    last_emit: Option<EmitSignature>,
    dirty: bool,
    dirty_queued: bool,
    status: Option<OpportunityStatus>,
    reason: Option<&'static str>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct EmitSignature {
    status: OpportunityStatus,
    sequence_a: u64,
    sequence_b: u64,
    sample_count: usize,
    reason: Option<&'static str>,
}

#[derive(Clone, Copy, Debug)]
struct Sample {
    timestamp_ns: i64,
    value_bps: f64,
}

#[derive(Default)]
struct RollingStats {
    samples: VecDeque<Sample>,
    mean_value: f64,
    m2: f64,
}

impl RollingStats {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            samples: VecDeque::with_capacity(capacity),
            mean_value: 0.0,
            m2: 0.0,
        }
    }

    fn clear(&mut self) {
        self.samples.clear();
        self.mean_value = 0.0;
        self.m2 = 0.0;
    }

    fn push(&mut self, sample: Sample, capacity: usize, lookback_ns: i64) {
        while self
            .samples
            .front()
            .is_some_and(|old| sample.timestamp_ns.saturating_sub(old.timestamp_ns) > lookback_ns)
        {
            if let Some(old) = self.samples.front().copied() {
                self.remove(old.value_bps);
                self.samples.pop_front();
            }
        }
        if self.samples.len() == capacity
            && let Some(old) = self.samples.front().copied()
        {
            self.remove(old.value_bps);
            self.samples.pop_front();
        }
        let next_count = self.samples.len() + 1;
        let delta = sample.value_bps - self.mean_value;
        self.mean_value += delta / next_count as f64;
        self.m2 += delta * (sample.value_bps - self.mean_value);
        self.samples.push_back(sample);
    }

    fn mean(&self) -> Option<f64> {
        (!self.samples.is_empty()).then_some(self.mean_value)
    }

    fn stddev(&self) -> Option<f64> {
        let count = self.samples.len();
        if count < 2 {
            return None;
        }
        Some((self.m2 / count as f64).max(0.0).sqrt())
    }

    fn remove(&mut self, value: f64) {
        let count = self.samples.len();
        if count <= 1 {
            self.mean_value = 0.0;
            self.m2 = 0.0;
            return;
        }
        let next_count = (count - 1) as f64;
        let next_mean = (count as f64 * self.mean_value - value) / next_count;
        self.m2 = (self.m2 - (value - self.mean_value) * (value - next_mean)).max(0.0);
        self.mean_value = next_mean;
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct QuoteWatermark {
    pub source_key: Arc<str>,
    pub asset_id: u32,
    pub exchange_ts_ns: i64,
    pub receive_ts_ns: i64,
    pub source_epoch: u64,
    pub source_sequence: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BboLevels {
    pub price_tick: DecimalUnit,
    pub quantity_lot: DecimalUnit,
    pub contract_multiplier: DecimalUnit,
    pub bid_price_ticks: i64,
    pub ask_price_ticks: i64,
    pub bid_quantity_lots: i64,
    pub ask_quantity_lots: i64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OpportunityEventV1 {
    pub schema_version: u32,
    pub event_sequence: u64,
    pub opportunity_key: Arc<str>,
    pub status: OpportunityStatus,
    pub economic_asset_key: Arc<str>,
    pub product_kind: ProductKind,
    pub quote_currency: Arc<str>,
    pub long_leg: LegIdentity,
    pub short_leg: LegIdentity,
    pub as_of_ns: i64,
    pub valid_until_ns: i64,
    pub gross_edge_quote_per_base: Option<f64>,
    pub gross_edge_bps: Option<f64>,
    pub top_size_base: Option<f64>,
    pub leg_time_skew_ms: Option<f64>,
    pub quote_age_ms: [Option<f64>; 2],
    pub bbo_levels: [BboLevels; 2],
    pub samples: usize,
    pub lookback_seconds: u64,
    pub mean_edge_bps: Option<f64>,
    pub volatility_bps: Option<f64>,
    pub z_score: Option<f64>,
    pub analysis_version: u32,
    pub config_digest: Arc<str>,
    pub cost_model_version: Option<String>,
    pub quality_flags: QualityFlags,
    pub reason_code: Option<Arc<str>>,
    pub watermarks: [QuoteWatermark; 2],
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LegIdentity {
    pub source_key: Arc<str>,
    pub asset_id: u32,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct QualityFlags {
    pub gross_only: bool,
    pub warmup: bool,
    pub invalid: bool,
}

#[derive(Clone, Copy)]
struct MarketBatchHeader {
    asset_id: u32,
    kind: u16,
    item_count: u16,
    stream_epoch: u64,
    exchange_ts: i64,
    receive_ts: i64,
}

struct MarketEventHandler {
    state: Arc<Mutex<AnalysisState>>,
    received: Arc<AtomicU64>,
    malformed: Arc<AtomicU64>,
    duplicates: Arc<AtomicU64>,
    lane_accepting: Arc<AtomicBool>,
}

struct AnalysisState {
    legs: Vec<LegState>,
    leg_index: HashMap<LegKey, usize>,
    pairs: Vec<PairState>,
    pairs_by_leg: Vec<Vec<usize>>,
    dirty_pairs: VecDeque<usize>,
    publisher: EventPublisher,
    event_source_id: u32,
    config: CrossExServiceConfig,
    config_digest: Arc<str>,
    publish_sequence: u64,
    publish_failures: u64,
    last_publish_error: Option<Arc<str>>,
    sample_capacity: usize,
    lookback_ns: i64,
    payload_buffer: Vec<u8>,
}

struct HeldSubscription {
    source: MarketSourceHandle,
    subscription: MarketSubscription,
}

/// In-process analysis service. TradingRuntime owns startup and shutdown order.
pub struct CrossExService {
    events: Arc<EventEngineHandle>,
    markets: Arc<MarketServiceCore>,
    config: CrossExServiceConfig,
    state: Arc<Mutex<AnalysisState>>,
    status: CrossExServiceState,
    subscriptions: Vec<HeldSubscription>,
    lane: Option<PrimaryAsyncLaneHandle>,
    received: Arc<AtomicU64>,
    malformed: Arc<AtomicU64>,
    duplicates: Arc<AtomicU64>,
    lane_accepting: Arc<AtomicBool>,
    monitor_stop: Option<Arc<AtomicBool>>,
    monitor: Option<JoinHandle<()>>,
    config_digest: Arc<str>,
}

impl CrossExService {
    pub fn new(
        events: Arc<EventEngineHandle>,
        markets: Arc<MarketServiceCore>,
        config: CrossExServiceConfig,
        publisher: EventPublisher,
    ) -> Result<Self, CrossExServiceError> {
        config.validate()?;
        let (legs, pairs, config_digest) = build_universe(&markets, &config)?;
        let sample_capacity = config.sample_capacity()?;
        let lookback_ns = i64::try_from(config.lookback_seconds)
            .ok()
            .and_then(|seconds| seconds.checked_mul(NS_PER_SECOND))
            .ok_or_else(|| CrossExServiceError::InvalidConfig("lookback is too large".into()))?;
        let sample_cells = pairs.len().checked_mul(sample_capacity).ok_or_else(|| {
            CrossExServiceError::InvalidConfig("statistic memory size overflow".into())
        })?;
        if sample_cells > config.max_total_samples {
            return Err(CrossExServiceError::InvalidConfig(format!(
                "pair windows require {sample_cells} sample cells; limit is {}",
                config.max_total_samples
            )));
        }
        let leg_index = legs
            .iter()
            .enumerate()
            .map(|(index, leg)| {
                (
                    LegKey {
                        source_id: leg.source_id,
                        asset_id: leg.binding.asset_id.0,
                    },
                    index,
                )
            })
            .collect::<HashMap<_, _>>();
        let mut pairs_by_leg = vec![Vec::new(); legs.len()];
        let mut pair_states = Vec::with_capacity(pairs.len());
        for pair in pairs {
            let index = pair_states.len();
            pairs_by_leg[pair.a].push(index);
            pairs_by_leg[pair.b].push(index);
            pair_states.push(pair);
        }
        let pair_count = pair_states.len();
        let legs = legs
            .into_iter()
            .map(|profile| LegState {
                profile,
                bbo: BboState::default(),
                last_sequence: 0,
                quality_reason: Some(Arc::from("awaiting_first_bbo")),
            })
            .collect();
        let digest: Arc<str> = Arc::from(config_digest);
        let event_source_id = publisher
            .allocate_source_streams(1)
            .map_err(|error| CrossExServiceError::Publisher(error.to_string()))?;
        Ok(Self {
            events,
            markets,
            config: config.clone(),
            state: Arc::new(Mutex::new(AnalysisState {
                legs,
                leg_index,
                pairs: pair_states
                    .into_iter()
                    .map(|mut pair| {
                        pair.stats = RollingStats::with_capacity(sample_capacity);
                        pair
                    })
                    .collect(),
                pairs_by_leg,
                dirty_pairs: VecDeque::with_capacity(pair_count),
                publisher,
                event_source_id,
                config,
                config_digest: digest.clone(),
                publish_sequence: 0,
                publish_failures: 0,
                last_publish_error: None,
                sample_capacity,
                lookback_ns,
                payload_buffer: Vec::with_capacity(8_192),
            })),
            status: CrossExServiceState::Stopped,
            subscriptions: Vec::new(),
            lane: None,
            received: Arc::new(AtomicU64::new(0)),
            malformed: Arc::new(AtomicU64::new(0)),
            duplicates: Arc::new(AtomicU64::new(0)),
            lane_accepting: Arc::new(AtomicBool::new(true)),
            monitor_stop: None,
            monitor: None,
            config_digest: digest,
        })
    }

    pub fn start(&mut self) -> Result<(), CrossExServiceError> {
        if self.status == CrossExServiceState::Running {
            return Ok(());
        }
        let mut sources = BTreeMap::new();
        for source in self.markets.list().iter() {
            if self
                .config
                .market_sources
                .iter()
                .any(|key| key == &source.source_key)
            {
                if !source.enabled {
                    return Err(CrossExServiceError::UnknownSource(
                        source.source_key.to_string(),
                    ));
                }
                if source.lifecycle != titan_market_service::ConnectorLifecycle::Running {
                    return Err(CrossExServiceError::SourceNotRunning(
                        source.source_key.to_string(),
                    ));
                }
                sources.insert(source.source_key.clone(), source.handle);
            }
        }
        for source_key in &self.config.market_sources {
            if !sources.contains_key(source_key) {
                return Err(CrossExServiceError::UnknownSource(source_key.to_string()));
            }
        }
        let assets = self
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .legs
            .iter()
            .map(|leg| u64::from(leg.profile.binding.asset_id.0))
            .collect::<BTreeSet<_>>();
        let selected_legs = self
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .legs
            .iter()
            .map(|leg| {
                (
                    leg.profile.source_key.clone(),
                    leg.profile.binding.asset_id,
                    leg.profile.handle,
                )
            })
            .collect::<Vec<_>>();
        let subscriptions = EVENT_TYPES
            .iter()
            .map(|event_type| PrimarySubscriptionSpec {
                event_type: Arc::from(*event_type),
                schema_version: MARKET_EVENT_SCHEMA_VERSION,
                qos: EventQos::ReliableOrdered,
                routing_keys: if *event_type == BBO_EVENT {
                    assets.iter().copied().collect::<Vec<_>>().into()
                } else {
                    Arc::from([])
                },
            })
            .collect::<Vec<_>>();
        let handler = Arc::new(MarketEventHandler {
            state: self.state.clone(),
            received: self.received.clone(),
            malformed: self.malformed.clone(),
            duplicates: self.duplicates.clone(),
            lane_accepting: self.lane_accepting.clone(),
        });
        let lane = self
            .events
            .register_primary_async_lane(
                &subscriptions,
                PrimaryAsyncLaneConfig {
                    capacity: self.config.lane_capacity,
                    critical_reserve: (self.config.lane_capacity / 8).max(16),
                    reliable_pending_capacity: (self.config.lane_capacity / 8).max(16),
                    snapshot_staging_capacity: (self.config.lane_capacity / 8).max(16),
                    control_capacity: 64,
                    runtime_mode: SubscriberRuntimeMode::SpinSleep,
                    spin_iterations: 256,
                    idle_sleep: Duration::from_micros(10),
                    cpu_affinity: None,
                    max_handler_duration: Duration::from_millis(100),
                },
                handler,
            )
            .map_err(|error| CrossExServiceError::Event(error.to_string()))?;
        let mut acquired = Vec::new();
        for (source_key, source) in sources {
            for (leg_source, asset_id, leg_handle) in &selected_legs {
                if *leg_source != source_key || *leg_handle != source {
                    continue;
                }
                match self.markets.subscribe(
                    source,
                    titan_market_service::MarketSubscribeRequest {
                        asset_id: *asset_id,
                        kinds: Arc::from([MarketDataKind::Bbo]),
                    },
                ) {
                    Ok(subscription) => acquired.push(HeldSubscription {
                        source,
                        subscription,
                    }),
                    Err(error) => {
                        let rollback_error = self.rollback_start(lane.token(), acquired).err();
                        self.status = CrossExServiceState::Failed;
                        let detail = rollback_error.map_or_else(
                            || error.to_string(),
                            |rollback| format!("{error}; startup rollback failed: {rollback}"),
                        );
                        return Err(CrossExServiceError::Market(detail));
                    }
                }
            }
        }
        self.subscriptions = acquired;
        self.lane_accepting.store(true, Ordering::Release);
        self.lane = Some(lane);
        self.status = CrossExServiceState::Running;
        let stop = Arc::new(AtomicBool::new(false));
        let monitor_stop = stop.clone();
        let state = self.state.clone();
        let max_age = self.config.max_quote_age_ms;
        let lane_accepting = self.lane_accepting.clone();
        let lane_ref = self.lane.as_ref().expect("lane assigned").token();
        let events = self.events.clone();
        let markets = self.markets.clone();
        let snapshot_requests = selected_legs
            .iter()
            .map(|(_, asset_id, handle)| (*handle, *asset_id))
            .collect::<Vec<_>>();
        self.monitor = Some(
            thread::Builder::new()
                .name("titan-crossex-health".into())
                .spawn(move || {
                    let interval = Duration::from_millis(max_age.clamp(20, 250) / 2);
                    let mut was_healthy = true;
                    while !monitor_stop.load(Ordering::Acquire) {
                        thread::sleep(interval.max(Duration::from_millis(10)));
                        if monitor_stop.load(Ordering::Acquire) {
                            break;
                        }
                        // A failed/lagging reliable lane must not let a previously good quote
                        // continue to appear valid. Polling uses the engine's live watermark.
                        let health = events.subscriber_health(lane_ref.0);
                        let healthy = health
                            .as_ref()
                            .is_some_and(|value| value.state == SubscriberState::Normal);
                        lane_accepting.store(healthy, Ordering::Release);
                        let now = now_ns();
                        let mut analysis = state.lock().unwrap_or_else(|error| error.into_inner());
                        if !healthy && was_healthy {
                            analysis.invalidate_all("lane_unhealthy", now);
                        } else if healthy {
                            if !was_healthy {
                                for (source, asset_id) in &snapshot_requests {
                                    let _ = markets.request_snapshot(*source, *asset_id);
                                }
                            }
                            analysis.expire_quotes(now);
                        }
                        analysis.retry_dirty(now);
                        was_healthy = healthy;
                    }
                })
                .map_err(|error| CrossExServiceError::Event(error.to_string()))?,
        );
        self.monitor_stop = Some(stop);
        Ok(())
    }

    pub fn snapshot(&self) -> CrossExServiceSnapshot {
        let lane_health = self.lane.as_ref().map(PrimaryAsyncLaneHandle::health);
        if let Some(health) = &lane_health {
            self.lane_accepting
                .store(health.state == SubscriberState::Normal, Ordering::Release);
        }
        let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let now = now_ns();
        let mut valid_quotes = 0;
        for leg in &state.legs {
            if leg.bbo.valid && quote_is_fresh(leg.bbo, now, &state.config) {
                valid_quotes += 1;
            }
        }
        let mut valid_opportunities = 0;
        let mut warming_opportunities = 0;
        let mut invalidated_opportunities = 0;
        for pair in &state.pairs {
            match pair.status {
                Some(OpportunityStatus::Valid) => valid_opportunities += 1,
                Some(OpportunityStatus::Warming) => warming_opportunities += 1,
                Some(OpportunityStatus::Invalidated) => invalidated_opportunities += 1,
                None => {}
            }
        }
        let quote_health = state
            .legs
            .iter()
            .map(|leg| {
                let fresh = quote_is_fresh(leg.bbo, now, &state.config);
                QuoteHealthSnapshot {
                    source_key: leg.profile.source_key.clone(),
                    asset_id: leg.profile.binding.asset_id.0,
                    valid: fresh,
                    reason: if fresh {
                        None
                    } else {
                        leg.quality_reason
                            .clone()
                            .or_else(|| Some(Arc::from("stale_quote")))
                    },
                    quote_age_ms: (leg.bbo.receive_ts > 0).then(|| {
                        now.saturating_sub(leg.bbo.receive_ts).max(0) as u64 / NS_PER_MS as u64
                    }),
                    exchange_ts_ns: leg.bbo.exchange_ts,
                    receive_ts_ns: leg.bbo.receive_ts,
                    source_epoch: leg.bbo.source_epoch,
                    source_sequence: leg.bbo.source_sequence,
                }
            })
            .collect::<Vec<_>>()
            .into();
        CrossExServiceSnapshot {
            state: self.status,
            subscribed_instruments: self.subscriptions.len(),
            received_market_events: self.received.load(Ordering::Relaxed),
            malformed_events: self.malformed.load(Ordering::Relaxed),
            duplicate_events: self.duplicates.load(Ordering::Relaxed),
            publish_failures: state.publish_failures,
            valid_quotes,
            total_pairs: state.pairs.len(),
            valid_opportunities,
            warming_opportunities,
            invalidated_opportunities,
            quote_health,
            config_digest: self.config_digest.clone(),
            last_publish_error: state.last_publish_error.clone(),
            lane_health,
        }
    }

    pub fn shutdown(&mut self, deadline: Instant) -> Result<(), CrossExServiceError> {
        if let Some(stop) = self.monitor_stop.take() {
            stop.store(true, Ordering::Release);
        }
        if let Some(monitor) = self.monitor.take() {
            let _ = monitor.join();
        }
        let mut failures = Vec::new();
        for held in self.subscriptions.drain(..) {
            if let Err(error) = self.markets.unsubscribe(held.source, held.subscription) {
                failures.push(error.to_string());
            }
        }
        if let Some(lane) = self.lane.take()
            && let Err(error) = self
                .events
                .unregister_primary_async_lane_before(lane.token(), deadline)
        {
            failures.push(error.to_string());
        }
        self.status = if failures.is_empty() {
            CrossExServiceState::Stopped
        } else {
            CrossExServiceState::Failed
        };
        if failures.is_empty() {
            Ok(())
        } else {
            Err(CrossExServiceError::Shutdown(failures.join("; ")))
        }
    }

    fn rollback_start(
        &self,
        token: PrimaryLaneToken,
        acquired: Vec<HeldSubscription>,
    ) -> Result<(), String> {
        let mut failures = Vec::new();
        for held in acquired {
            if let Err(error) = self.markets.unsubscribe(held.source, held.subscription) {
                failures.push(error.to_string());
            }
        }
        if let Err(error) = self
            .events
            .unregister_primary_async_lane_before(token, Instant::now() + Duration::from_secs(5))
        {
            failures.push(error.to_string());
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(failures.join("; "))
        }
    }
}

impl Drop for CrossExService {
    fn drop(&mut self) {
        let _ = self.shutdown(Instant::now() + Duration::from_secs(5));
    }
}

impl EventHandler for MarketEventHandler {
    fn handle(&self, event: EventView<'_>) -> Result<(), CoreError> {
        self.received.fetch_add(1, Ordering::Relaxed);
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let now = now_ns();
        if !self.lane_accepting.load(Ordering::Acquire) {
            state.invalidate_all("lane_unhealthy", now);
            return Ok(());
        }
        if event.schema_version != MARKET_EVENT_SCHEMA_VERSION {
            self.malformed.fetch_add(1, Ordering::Relaxed);
            if let Some(asset_id) = routed_asset_id(&event) {
                state.invalidate_key(
                    LegKey {
                        source_id: event.metadata.source_id,
                        asset_id,
                    },
                    "market_schema_mismatch",
                    now,
                );
            }
            return Ok(());
        }
        match event.event_type {
            BBO_EVENT => match decode_bbo(&event) {
                Ok((header, bid, ask)) => {
                    if u64::from(header.asset_id) != event.metadata.routing_key {
                        self.malformed.fetch_add(1, Ordering::Relaxed);
                        if let Some(asset_id) = routed_asset_id(&event) {
                            state.invalidate_key(
                                LegKey {
                                    source_id: event.metadata.source_id,
                                    asset_id,
                                },
                                "asset_route_mismatch",
                                now,
                            );
                        }
                        return Ok(());
                    }
                    let key = LegKey {
                        source_id: event.metadata.source_id,
                        asset_id: header.asset_id,
                    };
                    let Some(index) = state.leg_index.get(&key).copied() else {
                        // Routing keys contain only asset_id. Other MarketService sources may
                        // legitimately reuse that local ID, so an unselected (source, asset)
                        // pair is unrelated traffic rather than a malformed selected quote.
                        return Ok(());
                    };
                    let sequence = event.metadata.source_sequence;
                    if sequence == 0 {
                        self.malformed.fetch_add(1, Ordering::Relaxed);
                        state.invalidate_leg(index, "missing_source_sequence", now);
                        return Ok(());
                    }
                    if sequence <= state.legs[index].last_sequence {
                        self.duplicates.fetch_add(1, Ordering::Relaxed);
                        return Ok(());
                    }
                    let profile = &state.legs[index].profile;
                    let bid_price = bid.price_ticks as f64 * profile.price_tick_as_f64;
                    let ask_price = ask.price_ticks as f64 * profile.price_tick_as_f64;
                    let base_per_lot = profile.base_per_lot_as_f64;
                    let bid_base_qty = bid.quantity_lots as f64 * base_per_lot;
                    let ask_base_qty = ask.quantity_lots as f64 * base_per_lot;
                    let receive_ts = if header.receive_ts > 0 {
                        header.receive_ts
                    } else {
                        event.metadata.receive_ts
                    };
                    let exchange_ts = if header.exchange_ts > 0 {
                        header.exchange_ts
                    } else {
                        event.metadata.exchange_ts
                    };
                    let next = BboState {
                        valid: bid_price.is_finite()
                            && ask_price.is_finite()
                            && bid_base_qty.is_finite()
                            && ask_base_qty.is_finite()
                            && bid_price > 0.0
                            && ask_price > 0.0
                            && bid_price <= ask_price
                            && bid.quantity_lots >= 0
                            && ask.quantity_lots >= 0
                            && exchange_ts > 0
                            && receive_ts > 0
                            && exchange_ts <= receive_ts.saturating_add(NS_PER_SECOND)
                            && receive_ts <= now.saturating_add(NS_PER_SECOND),
                        bid_ticks: bid.price_ticks,
                        ask_ticks: ask.price_ticks,
                        bid_lots: bid.quantity_lots,
                        ask_lots: ask.quantity_lots,
                        bid_price,
                        ask_price,
                        bid_base_qty,
                        ask_base_qty,
                        exchange_ts,
                        receive_ts,
                        source_epoch: header.stream_epoch,
                        source_sequence: sequence,
                    };
                    if !next.valid {
                        self.malformed.fetch_add(1, Ordering::Relaxed);
                        state.invalidate_leg(index, "invalid_bbo", now);
                        state.legs[index].last_sequence = sequence;
                        return Ok(());
                    }
                    let epoch_changed = state.legs[index].bbo.valid
                        && header.stream_epoch != 0
                        && state.legs[index].bbo.source_epoch != header.stream_epoch;
                    if state.legs[index].bbo.valid
                        && !epoch_changed
                        && (exchange_ts < state.legs[index].bbo.exchange_ts
                            || receive_ts < state.legs[index].bbo.receive_ts)
                    {
                        self.malformed.fetch_add(1, Ordering::Relaxed);
                        state.invalidate_leg(index, "non_monotonic_timestamp", now);
                        state.legs[index].last_sequence = sequence;
                        return Ok(());
                    }
                    if epoch_changed {
                        state.reset_pairs_for_leg(index);
                    }
                    state.legs[index].bbo = next;
                    state.legs[index].last_sequence = sequence;
                    state.legs[index].bbo.source_sequence = sequence;
                    state.legs[index].quality_reason = None;
                    state.update_pairs_for_leg(index, now);
                }
                Err(_) => {
                    self.malformed.fetch_add(1, Ordering::Relaxed);
                    if let Some(asset_id) = routed_asset_id(&event) {
                        state.invalidate_key(
                            LegKey {
                                source_id: event.metadata.source_id,
                                asset_id,
                            },
                            "malformed_bbo",
                            now,
                        );
                    }
                }
            },
            STREAM_INVALIDATED_EVENT => {
                if event.payload.len() == 12 {
                    let asset_id = u32::from_le_bytes(event.payload[0..4].try_into().unwrap());
                    if u64::from(asset_id) != event.metadata.routing_key {
                        self.malformed.fetch_add(1, Ordering::Relaxed);
                        state.invalidate_source(
                            event.metadata.source_id,
                            "stream_invalidation_route_mismatch",
                            now,
                        );
                    } else {
                        state.invalidate_key(
                            LegKey {
                                source_id: event.metadata.source_id,
                                asset_id,
                            },
                            "stream_invalidated",
                            now,
                        );
                    }
                } else {
                    self.malformed.fetch_add(1, Ordering::Relaxed);
                    state.invalidate_source(
                        event.metadata.source_id,
                        "malformed_stream_invalidation",
                        now,
                    );
                }
            }
            STREAM_STATE_CHANGED_EVENT => {
                state.invalidate_source(
                    event.metadata.source_id,
                    "market_stream_state_changed",
                    now,
                );
            }
            _ => {
                self.malformed.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(())
    }
}

impl AnalysisState {
    fn update_pairs_for_leg(&mut self, leg_index: usize, now: i64) {
        for position in 0..self.pairs_by_leg[leg_index].len() {
            let pair_index = self.pairs_by_leg[leg_index][position];
            self.update_pair(pair_index, now);
        }
    }

    fn update_pair(&mut self, index: usize, now: i64) {
        let (a_index, b_index, direction, last_processed, last_bucket) = {
            let pair = &self.pairs[index];
            (
                pair.a,
                pair.b,
                pair.direction,
                pair.last_processed_timestamp,
                pair.last_sample_bucket,
            )
        };
        let a = self.legs[a_index].bbo;
        let b = self.legs[b_index].bbo;
        if !a.valid || !b.valid {
            self.invalidate_pair(index, "quote_unavailable", now);
            return;
        }
        if !quote_is_fresh(a, now, &self.config) || !quote_is_fresh(b, now, &self.config) {
            self.invalidate_pair(index, "stale_quote", now);
            return;
        }
        let skew = a.exchange_ts.abs_diff(b.exchange_ts);
        let max_skew_ns = self
            .config
            .max_cross_leg_skew_ms
            .saturating_mul(NS_PER_MS as u64);
        if skew > max_skew_ns {
            self.invalidate_pair(index, "cross_leg_skew", now);
            return;
        }
        let as_of = a.exchange_ts.max(b.exchange_ts);
        if last_processed.is_some_and(|last| as_of < last) {
            self.invalidate_pair(index, "non_monotonic_timestamp", now);
            return;
        }
        let (edge, reference_mid, top_size) = directional_metrics(a, b, direction);
        if !edge.is_finite() || !reference_mid.is_finite() || reference_mid <= 0.0 {
            self.invalidate_pair(index, "analysis_non_finite", now);
            return;
        }
        let edge_bps = edge / reference_mid * 10_000.0;
        if !edge_bps.is_finite() || !top_size.is_finite() {
            self.invalidate_pair(index, "analysis_non_finite", now);
            return;
        }
        let interval_ns = (self.config.sample_interval_ms as i64).saturating_mul(NS_PER_MS);
        let bucket = as_of.div_euclid(interval_ns);
        if last_bucket.is_none_or(|last| bucket > last) {
            self.pairs[index].stats.push(
                Sample {
                    timestamp_ns: as_of,
                    value_bps: edge_bps,
                },
                self.sample_capacity,
                self.lookback_ns,
            );
            self.pairs[index].last_sample_bucket = Some(bucket);
        }
        let statistics = &self.pairs[index].stats;
        if statistics.mean().is_some_and(|value| !value.is_finite())
            || statistics.stddev().is_some_and(|value| !value.is_finite())
        {
            self.invalidate_pair(index, "statistics_non_finite", now);
            return;
        }
        self.pairs[index].last_processed_timestamp = Some(as_of);
        self.pairs[index].reason = None;
        let status = if self.pairs[index].stats.samples.len() >= self.config.minimum_samples {
            OpportunityStatus::Valid
        } else {
            OpportunityStatus::Warming
        };
        self.emit_pair(
            index,
            status,
            None,
            Some((edge, edge_bps, top_size, reference_mid)),
            now,
        );
    }

    fn expire_quotes(&mut self, now: i64) {
        let expired = self
            .legs
            .iter()
            .enumerate()
            .filter_map(|(index, leg)| {
                (leg.bbo.valid && !quote_is_fresh(leg.bbo, now, &self.config)).then_some(index)
            })
            .collect::<Vec<_>>();
        for index in expired {
            self.invalidate_leg(index, "stale_quote", now);
        }
    }

    fn invalidate_all(&mut self, reason: &'static str, now: i64) {
        for leg in &mut self.legs {
            leg.bbo.valid = false;
            leg.quality_reason = Some(Arc::from(reason));
        }
        for pair in 0..self.pairs.len() {
            self.reset_pair(pair);
            self.invalidate_pair(pair, reason, now);
        }
    }

    fn invalidate_source(&mut self, source_id: u32, reason: &'static str, now: i64) {
        let indexes = self
            .legs
            .iter()
            .enumerate()
            .filter_map(|(index, leg)| (leg.profile.source_id == source_id).then_some(index))
            .collect::<Vec<_>>();
        for index in indexes {
            self.invalidate_leg(index, reason, now);
        }
    }

    fn invalidate_key(&mut self, key: LegKey, reason: &'static str, now: i64) {
        if let Some(index) = self.leg_index.get(&key).copied() {
            self.invalidate_leg(index, reason, now);
        }
    }

    fn invalidate_leg(&mut self, index: usize, reason: &'static str, now: i64) {
        self.legs[index].bbo.valid = false;
        self.legs[index].quality_reason = Some(Arc::from(reason));
        for position in 0..self.pairs_by_leg[index].len() {
            let pair = self.pairs_by_leg[index][position];
            self.reset_pair(pair);
            self.invalidate_pair(pair, reason, now);
        }
    }

    fn reset_pairs_for_leg(&mut self, index: usize) {
        for position in 0..self.pairs_by_leg[index].len() {
            let pair = self.pairs_by_leg[index][position];
            self.reset_pair(pair);
        }
    }

    fn reset_pair(&mut self, index: usize) {
        let pair = &mut self.pairs[index];
        pair.stats.clear();
        pair.last_sample_bucket = None;
        pair.last_processed_timestamp = None;
    }

    fn invalidate_pair(&mut self, index: usize, reason: &'static str, now: i64) {
        self.reset_pair(index);
        let should_emit = {
            let pair = &mut self.pairs[index];
            pair.reason = Some(reason);
            pair.status
                .is_some_and(|status| status != OpportunityStatus::Invalidated)
        };
        if should_emit {
            self.emit_pair(
                index,
                OpportunityStatus::Invalidated,
                Some(reason),
                None,
                now,
            );
        }
    }

    fn retry_dirty(&mut self, now: i64) {
        let retry_count = self.dirty_pairs.len();
        for _ in 0..retry_count {
            let Some(index) = self.dirty_pairs.pop_front() else {
                break;
            };
            self.pairs[index].dirty_queued = false;
            if !self.pairs[index].dirty {
                continue;
            }
            if self.pairs[index].reason.is_some() {
                let reason = self.pairs[index].reason;
                self.emit_pair(index, OpportunityStatus::Invalidated, reason, None, now);
            } else {
                self.update_pair(index, now);
            }
            if self.pairs[index].dirty {
                self.queue_dirty(index);
            }
        }
    }

    fn emit_pair(
        &mut self,
        pair_index: usize,
        status: OpportunityStatus,
        reason: Option<&'static str>,
        current: Option<(f64, f64, f64, f64)>,
        now: i64,
    ) {
        let (a_index, b_index, direction, key, sample_count, mean, volatility, stats, signature) = {
            let pair = &self.pairs[pair_index];
            let a = &self.legs[pair.a];
            let b = &self.legs[pair.b];
            let signature = EmitSignature {
                status,
                sequence_a: a.bbo.source_sequence,
                sequence_b: b.bbo.source_sequence,
                sample_count: pair.stats.samples.len(),
                reason,
            };
            (
                pair.a,
                pair.b,
                pair.direction,
                pair.opportunity_key.clone(),
                pair.stats.samples.len(),
                pair.stats.mean(),
                pair.stats.stddev(),
                pair.stats.samples.back().map(|sample| sample.value_bps),
                signature,
            )
        };
        let pair = &self.pairs[pair_index];
        if pair.last_emit.as_ref() == Some(&signature) && !pair.dirty {
            return;
        }
        if status == OpportunityStatus::Invalidated && pair.status.is_none() {
            self.pairs[pair_index].dirty = false;
            return;
        }
        let a = &self.legs[a_index];
        let b = &self.legs[b_index];
        let (long, short) = match direction {
            Direction::LongA => (a, b),
            Direction::LongB => (b, a),
        };
        let (edge, edge_bps, top_size, _) = current.unwrap_or((0.0, 0.0, 0.0, 0.0));
        let z_score = match (stats, mean, volatility) {
            (Some(value), Some(mean), Some(volatility)) if volatility > f64::EPSILON => {
                Some((value - mean) / volatility)
            }
            _ => None,
        };
        let valid_until =
            a.bbo
                .receive_ts
                .saturating_add((self.config.max_quote_age_ms as i64).saturating_mul(NS_PER_MS))
                .min(b.bbo.receive_ts.saturating_add(
                    (self.config.max_quote_age_ms as i64).saturating_mul(NS_PER_MS),
                ));
        let as_of = a.bbo.exchange_ts.max(b.bbo.exchange_ts);
        let event = OpportunityEventV1 {
            schema_version: OPPORTUNITY_SCHEMA_VERSION,
            event_sequence: self.publish_sequence.saturating_add(1),
            opportunity_key: key,
            status,
            economic_asset_key: long.profile.economic_asset_key.clone(),
            product_kind: long.profile.product_kind,
            quote_currency: long.profile.quote_currency.clone(),
            long_leg: LegIdentity {
                source_key: long.profile.source_key.clone(),
                asset_id: long.profile.binding.asset_id.0,
            },
            short_leg: LegIdentity {
                source_key: short.profile.source_key.clone(),
                asset_id: short.profile.binding.asset_id.0,
            },
            as_of_ns: as_of,
            valid_until_ns: valid_until,
            gross_edge_quote_per_base: (status != OpportunityStatus::Invalidated).then_some(edge),
            gross_edge_bps: (status != OpportunityStatus::Invalidated).then_some(edge_bps),
            top_size_base: (status != OpportunityStatus::Invalidated).then_some(top_size),
            leg_time_skew_ms: (a.bbo.exchange_ts > 0 && b.bbo.exchange_ts > 0)
                .then(|| a.bbo.exchange_ts.abs_diff(b.bbo.exchange_ts) as f64 / NS_PER_MS as f64),
            quote_age_ms: [
                (long.bbo.receive_ts > 0)
                    .then(|| now.saturating_sub(long.bbo.receive_ts) as f64 / NS_PER_MS as f64),
                (short.bbo.receive_ts > 0)
                    .then(|| now.saturating_sub(short.bbo.receive_ts) as f64 / NS_PER_MS as f64),
            ],
            bbo_levels: [
                BboLevels {
                    price_tick: long.profile.binding.price_tick,
                    quantity_lot: long.profile.binding.quantity_lot,
                    contract_multiplier: long.profile.binding.contract_multiplier,
                    bid_price_ticks: long.bbo.bid_ticks,
                    ask_price_ticks: long.bbo.ask_ticks,
                    bid_quantity_lots: long.bbo.bid_lots,
                    ask_quantity_lots: long.bbo.ask_lots,
                },
                BboLevels {
                    price_tick: short.profile.binding.price_tick,
                    quantity_lot: short.profile.binding.quantity_lot,
                    contract_multiplier: short.profile.binding.contract_multiplier,
                    bid_price_ticks: short.bbo.bid_ticks,
                    ask_price_ticks: short.bbo.ask_ticks,
                    bid_quantity_lots: short.bbo.bid_lots,
                    ask_quantity_lots: short.bbo.ask_lots,
                },
            ],
            samples: sample_count,
            lookback_seconds: self.config.lookback_seconds,
            mean_edge_bps: mean,
            volatility_bps: volatility,
            z_score,
            analysis_version: ANALYSIS_VERSION,
            config_digest: self.config_digest.clone(),
            cost_model_version: None,
            quality_flags: QualityFlags {
                gross_only: true,
                warmup: status == OpportunityStatus::Warming,
                invalid: status == OpportunityStatus::Invalidated,
            },
            reason_code: reason.map(Arc::from),
            watermarks: [
                QuoteWatermark {
                    source_key: long.profile.source_key.clone(),
                    asset_id: long.profile.binding.asset_id.0,
                    exchange_ts_ns: long.bbo.exchange_ts,
                    receive_ts_ns: long.bbo.receive_ts,
                    source_epoch: long.bbo.source_epoch,
                    source_sequence: long.bbo.source_sequence,
                },
                QuoteWatermark {
                    source_key: short.profile.source_key.clone(),
                    asset_id: short.profile.binding.asset_id.0,
                    exchange_ts_ns: short.bbo.exchange_ts,
                    receive_ts_ns: short.bbo.receive_ts,
                    source_epoch: short.bbo.source_epoch,
                    source_sequence: short.bbo.source_sequence,
                },
            ],
        };
        self.payload_buffer.clear();
        match serde_json::to_writer(&mut self.payload_buffer, &event) {
            Ok(()) => {}
            Err(error) => {
                self.record_publish_failure(error.to_string());
                self.mark_dirty(pair_index);
                return;
            }
        }
        let payload = &self.payload_buffer;
        let sequence = event.event_sequence;
        match self.publisher.publish_with_metadata(
            OPPORTUNITY_EVENT,
            OPPORTUNITY_SCHEMA_VERSION,
            payload,
            EventPublishMetadata {
                source_id: self.event_source_id,
                source_sequence: sequence,
                exchange_ts: as_of,
                receive_ts: now,
                routing_key: stable_key(&event.opportunity_key),
                ..EventPublishMetadata::default()
            },
            TraceContext::default(),
        ) {
            Ok(()) => {
                self.publish_sequence = sequence;
                let pair = &mut self.pairs[pair_index];
                pair.last_emit = Some(signature);
                pair.status = Some(status);
                pair.reason = reason;
                pair.dirty = false;
                if !self.pairs.iter().any(|pair| pair.dirty) {
                    self.last_publish_error = None;
                }
            }
            Err(error) => {
                self.record_publish_failure(error.to_string());
                self.mark_dirty(pair_index);
            }
        }
    }

    fn mark_dirty(&mut self, pair_index: usize) {
        self.pairs[pair_index].dirty = true;
        self.queue_dirty(pair_index);
    }

    fn queue_dirty(&mut self, pair_index: usize) {
        let pair = &mut self.pairs[pair_index];
        if !pair.dirty_queued {
            pair.dirty_queued = true;
            self.dirty_pairs.push_back(pair_index);
        }
    }

    fn record_publish_failure(&mut self, error: String) {
        self.publish_failures = self.publish_failures.saturating_add(1);
        self.last_publish_error = Some(Arc::from(error));
    }
}

fn build_universe(
    markets: &Arc<MarketServiceCore>,
    config: &CrossExServiceConfig,
) -> Result<(Vec<LegProfile>, Vec<PairState>, String), CrossExServiceError> {
    config.validate()?;
    if !config.enabled {
        return Ok((Vec::new(), Vec::new(), digest_config(config, &[])));
    }
    let mut mappings = BTreeMap::new();
    for identity in &config.instruments {
        if mappings
            .insert((identity.source_key.clone(), identity.asset_id), identity)
            .is_some()
        {
            return Err(CrossExServiceError::Identity(format!(
                "duplicate profile for {} asset {}",
                identity.source_key, identity.asset_id
            )));
        }
    }
    let selected_sources: BTreeSet<Arc<str>> = config.market_sources.iter().cloned().collect();
    let mut legs = Vec::new();
    let mut used_mappings = BTreeSet::new();
    for source in markets.list().iter() {
        if !selected_sources.contains(&source.source_key) {
            continue;
        }
        if !source.enabled {
            return Err(CrossExServiceError::UnknownSource(
                source.source_key.to_string(),
            ));
        }
        if source.lifecycle != titan_market_service::ConnectorLifecycle::Running {
            return Err(CrossExServiceError::SourceNotRunning(
                source.source_key.to_string(),
            ));
        }
        let definition = markets
            .definition(source.handle)
            .map_err(|error| CrossExServiceError::Market(error.to_string()))?;
        for binding in definition.instruments.iter() {
            let key = (source.source_key.clone(), binding.asset_id.0);
            let identity = mappings.get(&key).ok_or_else(|| {
                CrossExServiceError::Identity(format!(
                    "missing economic identity for {} asset {}",
                    source.source_key, binding.asset_id.0
                ))
            })?;
            used_mappings.insert(key);
            if !config.product_kinds.contains(&identity.product_kind) {
                continue;
            }
            validate_binding(binding, &identity.economic_asset_key)?;
            let quote = binding.linear_quote_currency.as_ref().ok_or_else(|| {
                CrossExServiceError::InvalidInstrument(format!(
                    "{} asset {} has no linear quote currency",
                    source.source_key, binding.asset_id.0
                ))
            })?;
            if !valid_identifier(quote) {
                return Err(CrossExServiceError::InvalidInstrument(format!(
                    "{} asset {} has an empty quote currency",
                    source.source_key, binding.asset_id.0
                )));
            }
            legs.push(LegProfile {
                source_key: source.source_key.clone(),
                source_id: source.market_stream.0,
                source_definition_version: source.definition_version,
                handle: source.handle,
                binding: binding.clone(),
                price_tick_as_f64: binding.price_tick.as_f64(),
                base_per_lot_as_f64: binding.quantity_lot.as_f64()
                    * binding.contract_multiplier.as_f64(),
                economic_asset_key: identity.economic_asset_key.clone(),
                product_kind: identity.product_kind,
                quote_currency: quote.clone(),
            });
        }
    }
    for key in mappings.keys() {
        if selected_sources.contains(&key.0) && !used_mappings.contains(key) {
            return Err(CrossExServiceError::Identity(format!(
                "profile {} asset {} does not exist in its market source",
                key.0, key.1
            )));
        }
    }
    if legs.is_empty() {
        return Err(CrossExServiceError::InvalidConfig(
            "configured selectors produce an empty instrument universe".into(),
        ));
    }
    legs.sort_by(|a, b| {
        a.source_key
            .cmp(&b.source_key)
            .then_with(|| a.binding.asset_id.0.cmp(&b.binding.asset_id.0))
    });
    let mut groups: BTreeMap<(Arc<str>, ProductKind, Arc<str>), Vec<usize>> = BTreeMap::new();
    for (index, leg) in legs.iter().enumerate() {
        groups
            .entry((
                leg.economic_asset_key.clone(),
                leg.product_kind,
                leg.quote_currency.clone(),
            ))
            .or_default()
            .push(index);
    }
    let mut pairs = Vec::new();
    let mut distinct_pair_count: usize = 0;
    let mut pairs_per_asset: BTreeMap<Arc<str>, usize> = BTreeMap::new();
    let sample_capacity = config.sample_capacity()?;
    for ((economic_asset, product_kind, _quote), group) in groups {
        for left in 0..group.len() {
            for right in left + 1..group.len() {
                let a = group[left];
                let b = group[right];
                if legs[a].source_key == legs[b].source_key {
                    continue;
                }
                let per_asset_pairs = pairs_per_asset.entry(economic_asset.clone()).or_default();
                *per_asset_pairs = per_asset_pairs.checked_add(1).ok_or_else(|| {
                    CrossExServiceError::InvalidConfig("pair count overflow".into())
                })?;
                distinct_pair_count = distinct_pair_count.checked_add(1).ok_or_else(|| {
                    CrossExServiceError::InvalidConfig("pair count overflow".into())
                })?;
                if *per_asset_pairs > config.max_pairs_per_asset {
                    return Err(CrossExServiceError::InvalidConfig(format!(
                        "economic asset {economic_asset} exceeds max_pairs_per_asset"
                    )));
                }
                let next_pair_states = pairs.len().checked_add(2).ok_or_else(|| {
                    CrossExServiceError::InvalidConfig("directional pair count overflow".into())
                })?;
                validate_pair_state_limit(next_pair_states, config.max_total_pairs)?;
                let sample_cells =
                    next_pair_states
                        .checked_mul(sample_capacity)
                        .ok_or_else(|| {
                            CrossExServiceError::InvalidConfig(
                                "statistic memory size overflow".into(),
                            )
                        })?;
                if sample_cells > config.max_total_samples {
                    return Err(CrossExServiceError::InvalidConfig(format!(
                        "pair windows require {sample_cells} sample cells; limit is {}",
                        config.max_total_samples
                    )));
                }
                pairs.try_reserve(2).map_err(|_| {
                    CrossExServiceError::InvalidConfig(
                        "cannot reserve the configured directional pair capacity".into(),
                    )
                })?;
                for direction in [Direction::LongA, Direction::LongB] {
                    let suffix = match direction {
                        Direction::LongA => "long_a",
                        Direction::LongB => "long_b",
                    };
                    let base_key = stable_opportunity_key(
                        economic_asset.as_ref(),
                        product_kind,
                        legs[a].quote_currency.as_ref(),
                        &legs[a],
                        &legs[b],
                        direction,
                    );
                    pairs.push(PairState {
                        a,
                        b,
                        direction,
                        opportunity_key: Arc::from(format!("{base_key}|{suffix}")),
                        stats: RollingStats::default(),
                        last_sample_bucket: None,
                        last_processed_timestamp: None,
                        last_emit: None,
                        dirty: false,
                        dirty_queued: false,
                        status: None,
                        reason: None,
                    });
                }
            }
        }
    }
    if distinct_pair_count == 0 {
        return Err(CrossExServiceError::NoComparablePairs);
    }
    // Each cross-source instrument pair has two independent directional states. Apply the
    // configured cap to the states we actually allocate, not only to unordered leg pairs.
    validate_pair_state_limit(pairs.len(), config.max_total_pairs)?;
    Ok((legs.clone(), pairs, digest_config(config, &legs)))
}

fn validate_pair_state_limit(count: usize, limit: usize) -> Result<(), CrossExServiceError> {
    if count > limit {
        return Err(CrossExServiceError::InvalidConfig(format!(
            "universe has {count} directional pairs; limit is {limit}"
        )));
    }
    Ok(())
}

#[derive(Serialize)]
struct DigestLeg<'a> {
    source_key: &'a str,
    source_definition_version: u64,
    asset_id: u32,
    economic_asset_key: &'a str,
    product_kind: ProductKind,
    quote_currency: &'a str,
    price_tick: (u64, u8),
    quantity_lot: (u64, u8),
    contract_multiplier: (u64, u8),
    min_quantity: Option<(u64, u8)>,
    min_notional_quote: Option<(u64, u8)>,
}

fn digest_config(config: &CrossExServiceConfig, legs: &[LegProfile]) -> String {
    let digest_legs = legs
        .iter()
        .map(|leg| DigestLeg {
            source_key: &leg.source_key,
            source_definition_version: leg.source_definition_version,
            asset_id: leg.binding.asset_id.0,
            economic_asset_key: &leg.economic_asset_key,
            product_kind: leg.product_kind,
            quote_currency: &leg.quote_currency,
            price_tick: (
                leg.binding.price_tick.coefficient(),
                leg.binding.price_tick.scale(),
            ),
            quantity_lot: (
                leg.binding.quantity_lot.coefficient(),
                leg.binding.quantity_lot.scale(),
            ),
            contract_multiplier: (
                leg.binding.contract_multiplier.coefficient(),
                leg.binding.contract_multiplier.scale(),
            ),
            min_quantity: leg
                .binding
                .min_quantity
                .map(|unit| (unit.coefficient(), unit.scale())),
            min_notional_quote: leg
                .binding
                .min_notional_quote
                .map(|unit| (unit.coefficient(), unit.scale())),
        })
        .collect::<Vec<_>>();
    let mut hash = Sha256::new();
    hash.update(serde_json::to_vec(config).unwrap_or_default());
    hash.update(serde_json::to_vec(&digest_legs).unwrap_or_default());
    let digest = hash.finalize();
    hash_hex(&digest)
}

fn stable_opportunity_key(
    economic_asset: &str,
    product_kind: ProductKind,
    quote_currency: &str,
    a: &LegProfile,
    b: &LegProfile,
    direction: Direction,
) -> String {
    let mut hash = Sha256::new();
    for value in [
        economic_asset.as_bytes(),
        quote_currency.as_bytes(),
        a.source_key.as_bytes(),
        b.source_key.as_bytes(),
    ] {
        hash.update((value.len() as u64).to_le_bytes());
        hash.update(value);
    }
    hash.update([product_kind as u8]);
    hash.update(a.binding.asset_id.0.to_le_bytes());
    hash.update(b.binding.asset_id.0.to_le_bytes());
    hash.update([direction as u8]);
    let digest = hash.finalize();
    format!("sha256:{}", hash_hex(&digest))
}

fn hash_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn validate_binding(
    binding: &MarketInstrumentBinding,
    economic_asset: &str,
) -> Result<(), CrossExServiceError> {
    let price_tick = binding.price_tick.as_f64();
    let quantity_lot = binding.quantity_lot.as_f64();
    let contract_multiplier = binding.contract_multiplier.as_f64();
    let base_per_lot = quantity_lot * contract_multiplier;
    if binding.price_tick.coefficient() == 0
        || binding.quantity_lot.coefficient() == 0
        || binding.contract_multiplier.coefficient() == 0
        || !price_tick.is_finite()
        || price_tick <= 0.0
        || !quantity_lot.is_finite()
        || quantity_lot <= 0.0
        || !contract_multiplier.is_finite()
        || contract_multiplier <= 0.0
        || !base_per_lot.is_finite()
        || base_per_lot <= 0.0
        || !valid_identifier(economic_asset)
    {
        return Err(CrossExServiceError::InvalidInstrument(format!(
            "asset {} has zero or missing unit facts",
            binding.asset_id.0
        )));
    }
    Ok(())
}

fn valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_IDENTITY_BYTES
        && value.is_ascii()
        && !value
            .bytes()
            .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
}

fn decode_bbo(
    event: &EventView<'_>,
) -> Result<(MarketBatchHeader, DepthItemV1, DepthItemV1), &'static str> {
    let payload = event.payload;
    if payload.len() != MarketBatchHeaderV1::ENCODED_LEN + 2 * DepthItemV1::ENCODED_LEN {
        return Err("BBO payload length is invalid");
    }
    let u16_at = |offset| u16::from_le_bytes(payload[offset..offset + 2].try_into().unwrap());
    let u32_at = |offset| u32::from_le_bytes(payload[offset..offset + 4].try_into().unwrap());
    let u64_at = |offset| u64::from_le_bytes(payload[offset..offset + 8].try_into().unwrap());
    let i64_at = |offset| i64::from_le_bytes(payload[offset..offset + 8].try_into().unwrap());
    let header = MarketBatchHeader {
        asset_id: u32_at(0),
        kind: u16_at(4),
        item_count: u16_at(8),
        stream_epoch: u64_at(12),
        exchange_ts: i64_at(36),
        receive_ts: i64_at(44),
    };
    if header.kind != 4
        || header.item_count != 2
        || payload[6..8] != [0, 0]
        || payload[10..12] != [0, 0]
    {
        return Err("BBO header kind, count, or reserved bytes are invalid");
    }
    let decode_item = |offset: usize| {
        let bytes = &payload[offset..offset + DepthItemV1::ENCODED_LEN];
        let item = DepthItemV1 {
            price_ticks: i64::from_le_bytes(bytes[0..8].try_into().unwrap()),
            quantity_lots: i64::from_le_bytes(bytes[8..16].try_into().unwrap()),
            side: bytes[16],
            action: bytes[17],
            reserved: bytes[18..24].try_into().unwrap(),
        };
        if item.reserved != [0; 6]
            || item.price_ticks <= 0
            || item.quantity_lots < 0
            || !matches!(item.action, 1 | 2)
            || (item.quantity_lots == 0) != (item.action == 2)
        {
            return Err("BBO item has invalid price, quantity, action, or reserved fields");
        }
        Ok(item)
    };
    let first = decode_item(MarketBatchHeaderV1::ENCODED_LEN)?;
    let second = decode_item(MarketBatchHeaderV1::ENCODED_LEN + DepthItemV1::ENCODED_LEN)?;
    let (bid, ask) = match (first.side, second.side) {
        (1, 2) => (first, second),
        (2, 1) => (second, first),
        _ => return Err("BBO item sides must contain exactly one bid and one ask"),
    };
    Ok((header, bid, ask))
}

fn quote_is_fresh(bbo: BboState, now: i64, config: &CrossExServiceConfig) -> bool {
    if !bbo.valid || bbo.receive_ts <= 0 || now < bbo.receive_ts {
        return false;
    }
    now.saturating_sub(bbo.receive_ts) <= (config.max_quote_age_ms as i64).saturating_mul(NS_PER_MS)
}

fn directional_metrics(a: BboState, b: BboState, direction: Direction) -> (f64, f64, f64) {
    let reference_mid = (a.bid_price + a.ask_price + b.bid_price + b.ask_price) / 4.0;
    match direction {
        Direction::LongA => (
            b.bid_price - a.ask_price,
            reference_mid,
            a.ask_base_qty.min(b.bid_base_qty),
        ),
        Direction::LongB => (
            a.bid_price - b.ask_price,
            reference_mid,
            b.ask_base_qty.min(a.bid_base_qty),
        ),
    }
}

fn routed_asset_id(event: &EventView<'_>) -> Option<u32> {
    u32::try_from(event.metadata.routing_key).ok()
}

fn stable_key(value: &str) -> u64 {
    value
        .as_bytes()
        .iter()
        .fold(0xcbf29ce484222325_u64, |hash, byte| {
            (hash ^ u64::from(*byte)).wrapping_mul(0x100000001b3)
        })
}

fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(i64::MAX as u128) as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    struct CaptureEvent(std::sync::mpsc::Sender<(Vec<u8>, EventPublishMetadata)>);

    impl EventHandler for CaptureEvent {
        fn handle(&self, event: EventView<'_>) -> Result<(), CoreError> {
            self.0
                .send((event.payload.to_vec(), event.metadata))
                .unwrap();
            Ok(())
        }
    }

    fn binding(asset_id: u32) -> MarketInstrumentBinding {
        let unit = "1".parse().unwrap();
        MarketInstrumentBinding {
            native_symbol: Arc::from("BTC-PERP"),
            asset_id: titan_market_service::AssetId(asset_id),
            price_tick: "0.01".parse().unwrap(),
            quantity_lot: unit,
            contract_multiplier: unit,
            min_quantity: None,
            min_notional_quote: None,
            linear_quote_currency: Some(Arc::from("USDT")),
        }
    }

    fn market_source(source_key: &str, asset_id: u32) -> MarketSourceDefinition {
        MarketSourceDefinition {
            source_key: Arc::from(source_key),
            connector_type: Arc::from("test"),
            connector_config: Arc::from([]),
            instruments: Arc::from([binding(asset_id)]),
            enabled: true,
            definition_version: 1,
        }
    }

    #[test]
    fn disabled_configuration_keeps_legacy_default_closed() {
        let config = CrossExServiceConfig::default();
        assert!(!config.enabled);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn enabled_configuration_requires_explicit_identity_and_bbo_only() {
        let mut config = CrossExServiceConfig {
            enabled: true,
            market_sources: vec![Arc::from("venue_a")],
            product_kinds: vec![ProductKind::LinearPerpetual],
            instruments: vec![CrossExInstrumentIdentity {
                source_key: Arc::from("venue_a"),
                asset_id: 1,
                economic_asset_key: Arc::from("BTC"),
                product_kind: ProductKind::LinearPerpetual,
            }],
            ..CrossExServiceConfig::default()
        };
        assert!(config.validate().is_ok());
        config.market_data.push(CrossExMarketData::Depth);
        assert!(matches!(
            config.validate(),
            Err(CrossExServiceError::UnsupportedDataKind(_))
        ));
    }

    #[test]
    fn enabled_configuration_rejects_sample_window_that_cannot_warm_up() {
        let config = CrossExServiceConfig {
            enabled: true,
            market_sources: vec![Arc::from("venue_a"), Arc::from("venue_b")],
            product_kinds: vec![ProductKind::LinearPerpetual],
            instruments: vec![
                CrossExInstrumentIdentity {
                    source_key: Arc::from("venue_a"),
                    asset_id: 1,
                    economic_asset_key: Arc::from("BTC"),
                    product_kind: ProductKind::LinearPerpetual,
                },
                CrossExInstrumentIdentity {
                    source_key: Arc::from("venue_b"),
                    asset_id: 2,
                    economic_asset_key: Arc::from("BTC"),
                    product_kind: ProductKind::LinearPerpetual,
                },
            ],
            minimum_samples: 3,
            sample_interval_ms: 1_000,
            lookback_seconds: 1,
            ..CrossExServiceConfig::default()
        };
        assert!(matches!(
            config.validate(),
            Err(CrossExServiceError::InvalidConfig(_))
        ));
    }

    #[test]
    fn market_source_validation_requires_complete_explicit_profiles() {
        let mut config = CrossExServiceConfig {
            enabled: true,
            market_sources: vec![Arc::from("venue_a"), Arc::from("venue_b")],
            product_kinds: vec![ProductKind::LinearPerpetual],
            instruments: vec![
                CrossExInstrumentIdentity {
                    source_key: Arc::from("venue_a"),
                    asset_id: 1,
                    economic_asset_key: Arc::from("BTC"),
                    product_kind: ProductKind::LinearPerpetual,
                },
                CrossExInstrumentIdentity {
                    source_key: Arc::from("venue_b"),
                    asset_id: 2,
                    economic_asset_key: Arc::from("BTC"),
                    product_kind: ProductKind::LinearPerpetual,
                },
            ],
            ..CrossExServiceConfig::default()
        };
        let sources = [market_source("venue_a", 1), market_source("venue_b", 2)];
        assert!(config.validate_market_sources(&sources).is_ok());
        config.instruments.pop();
        assert!(matches!(
            config.validate_market_sources(&sources),
            Err(CrossExServiceError::Identity(_))
        ));
    }

    #[test]
    fn bbo_decoder_checks_header_sides_and_reserved_fields() {
        let mut payload =
            vec![0_u8; MarketBatchHeaderV1::ENCODED_LEN + 2 * DepthItemV1::ENCODED_LEN];
        payload[0..4].copy_from_slice(&7_u32.to_le_bytes());
        payload[4..6].copy_from_slice(&4_u16.to_le_bytes());
        payload[8..10].copy_from_slice(&2_u16.to_le_bytes());
        payload[36..44].copy_from_slice(&10_i64.to_le_bytes());
        payload[44..52].copy_from_slice(&11_i64.to_le_bytes());
        for (offset, side, ticks) in [(52, 1_u8, 100_i64), (76, 2_u8, 101_i64)] {
            payload[offset..offset + 8].copy_from_slice(&ticks.to_le_bytes());
            payload[offset + 8..offset + 16].copy_from_slice(&2_i64.to_le_bytes());
            payload[offset + 16] = side;
            payload[offset + 17] = 1;
        }
        let view = EventView {
            event_type: BBO_EVENT,
            schema_version: MARKET_EVENT_SCHEMA_VERSION,
            payload: &payload,
            metadata: EventPublishMetadata {
                source_id: 1,
                source_sequence: 2,
                routing_key: 7,
                ..EventPublishMetadata::default()
            },
            trace: TraceContext::default(),
        };
        let (_, bid, ask) = decode_bbo(&view).unwrap();
        assert_eq!((bid.price_ticks, ask.price_ticks), (100, 101));
        let mut malformed = payload.clone();
        malformed[70] = 1;
        let view = EventView {
            payload: &malformed,
            ..view
        };
        assert!(decode_bbo(&view).is_err());
    }

    #[test]
    fn rolling_statistics_drop_old_samples_and_stay_bounded() {
        let mut stats = RollingStats::with_capacity(2);
        stats.push(
            Sample {
                timestamp_ns: 0,
                value_bps: 1.0,
            },
            2,
            100,
        );
        stats.push(
            Sample {
                timestamp_ns: 50,
                value_bps: 3.0,
            },
            2,
            100,
        );
        assert_eq!(stats.mean(), Some(2.0));
        stats.push(
            Sample {
                timestamp_ns: 150,
                value_bps: 5.0,
            },
            2,
            100,
        );
        assert_eq!(stats.samples.len(), 2);
        assert_eq!(stats.mean(), Some(4.0));
        stats.push(
            Sample {
                timestamp_ns: 300,
                value_bps: 7.0,
            },
            2,
            100,
        );
        assert_eq!(stats.samples.len(), 1);
        assert_eq!(stats.mean(), Some(7.0));
    }

    #[test]
    fn rolling_statistics_remain_accurate_over_repeated_eviction() {
        let mut stats = RollingStats::with_capacity(32);
        for value in 0..10_000 {
            stats.push(
                Sample {
                    timestamp_ns: value,
                    value_bps: value as f64,
                },
                32,
                i64::MAX,
            );
        }
        let values = stats
            .samples
            .iter()
            .map(|sample| sample.value_bps)
            .collect::<Vec<_>>();
        let expected_mean = values.iter().sum::<f64>() / values.len() as f64;
        let expected_stddev = (values
            .iter()
            .map(|value| (value - expected_mean).powi(2))
            .sum::<f64>()
            / values.len() as f64)
            .sqrt();
        assert_eq!(stats.samples.len(), 32);
        assert!((stats.mean().unwrap() - expected_mean).abs() < 1e-6);
        assert!((stats.stddev().unwrap() - expected_stddev).abs() < 1e-6);
    }

    #[test]
    fn quote_age_and_pair_key_hash_are_deterministic() {
        let config = CrossExServiceConfig {
            max_quote_age_ms: 50,
            ..CrossExServiceConfig::default()
        };
        let bbo = BboState {
            valid: true,
            receive_ts: 100 * NS_PER_MS,
            ..BboState::default()
        };
        assert!(quote_is_fresh(bbo, 150 * NS_PER_MS, &config));
        assert!(!quote_is_fresh(bbo, 151 * NS_PER_MS, &config));
        assert_eq!(stable_key("asset|venue_a:1"), stable_key("asset|venue_a:1"));
    }

    #[test]
    fn directional_edges_and_top_size_match_reference_formulas() {
        let a = BboState {
            bid_price: 99.0,
            ask_price: 101.0,
            bid_base_qty: 4.0,
            ask_base_qty: 3.0,
            ..BboState::default()
        };
        let b = BboState {
            bid_price: 103.0,
            ask_price: 105.0,
            bid_base_qty: 2.0,
            ask_base_qty: 5.0,
            ..BboState::default()
        };
        let (long_a_edge, mid, long_a_size) = directional_metrics(a, b, Direction::LongA);
        let (long_b_edge, _, long_b_size) = directional_metrics(a, b, Direction::LongB);
        assert_eq!(long_a_edge, 2.0);
        assert_eq!(long_b_edge, -6.0);
        assert_eq!(mid, 102.0);
        assert_eq!(long_a_size, 2.0);
        assert_eq!(long_b_size, 4.0);
    }

    #[test]
    fn pair_limit_counts_both_directional_states() {
        assert!(validate_pair_state_limit(2, 2).is_ok());
        assert!(matches!(
            validate_pair_state_limit(2, 1),
            Err(CrossExServiceError::InvalidConfig(_))
        ));
    }

    #[test]
    fn config_digest_does_not_depend_on_runtime_allocated_source_ids() {
        let config = CrossExServiceConfig::default();
        let a = test_leg("venue_a", 1, 11);
        let mut b = test_leg("venue_a", 99, 11);
        b.profile.source_id = 99;
        assert_eq!(
            digest_config(&config, &[a.profile]),
            digest_config(&config, &[b.profile])
        );
    }

    #[test]
    fn opportunity_v1_keeps_bbo_and_watermarks_in_long_short_order() {
        let engine = titan_event_engine::EventEngine::new(Default::default()).unwrap();
        let events = Arc::new(engine.handle());
        events
            .register_event(
                OPPORTUNITY_EVENT,
                OPPORTUNITY_SCHEMA_VERSION,
                titan_event_engine::EventClass::Market,
                titan_event_engine::PoolKind::MarketBatch,
            )
            .unwrap();
        engine.start().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        events
            .register_fast_lane(
                OPPORTUNITY_EVENT,
                OPPORTUNITY_SCHEMA_VERSION,
                Vec::new(),
                Arc::new(CaptureEvent(tx)),
            )
            .unwrap();
        let gate = Arc::new(titan_core_types::ActivationGate::new());
        assert!(gate.activate());
        let publisher = EventPublisher::new(
            titan_core_types::ComponentIdentity::new("titan.crossex", "test-publisher"),
            BTreeMap::from([(
                Arc::<str>::from(OPPORTUNITY_EVENT),
                BTreeSet::from([OPPORTUNITY_SCHEMA_VERSION]),
            )]),
            gate,
            Arc::new(titan_event_engine::EventControlAdapter::new(
                events.as_ref().clone(),
            )),
        );
        let event_source_id = publisher.allocate_source_streams(1).unwrap();
        let timestamp = now_ns();
        let a = test_leg("venue_a", 1, 11);
        let b = test_leg("venue_b", 2, 22);
        let pair = |direction, suffix: &str| PairState {
            a: 0,
            b: 1,
            direction,
            opportunity_key: Arc::from(format!("test-opportunity|{suffix}")),
            stats: RollingStats::with_capacity(4),
            last_sample_bucket: None,
            last_processed_timestamp: None,
            last_emit: None,
            dirty: false,
            dirty_queued: false,
            status: None,
            reason: None,
        };
        let pair_long_a = pair(Direction::LongA, "long_a");
        let pair_long_b = pair(Direction::LongB, "long_b");
        let state = Arc::new(Mutex::new(AnalysisState {
            legs: vec![a, b],
            leg_index: HashMap::from([
                (
                    LegKey {
                        source_id: 1,
                        asset_id: 11,
                    },
                    0,
                ),
                (
                    LegKey {
                        source_id: 2,
                        asset_id: 22,
                    },
                    1,
                ),
            ]),
            pairs: vec![pair_long_a, pair_long_b],
            pairs_by_leg: vec![vec![0, 1], vec![0, 1]],
            dirty_pairs: VecDeque::new(),
            publisher,
            event_source_id,
            config: CrossExServiceConfig {
                max_quote_age_ms: 10_000,
                ..CrossExServiceConfig::default()
            },
            config_digest: Arc::from("test-config"),
            publish_sequence: 0,
            publish_failures: 0,
            last_publish_error: None,
            sample_capacity: 4,
            lookback_ns: NS_PER_SECOND,
            payload_buffer: Vec::with_capacity(8_192),
        }));
        let handler = MarketEventHandler {
            state: state.clone(),
            received: Arc::new(AtomicU64::new(0)),
            malformed: Arc::new(AtomicU64::new(0)),
            duplicates: Arc::new(AtomicU64::new(0)),
            lane_accepting: Arc::new(AtomicBool::new(true)),
        };
        let a_payload = test_bbo_payload(11, 100, 101, 3, 4, timestamp);
        handler
            .handle(EventView {
                event_type: BBO_EVENT,
                schema_version: MARKET_EVENT_SCHEMA_VERSION,
                payload: &a_payload,
                metadata: EventPublishMetadata {
                    source_id: 1,
                    source_sequence: 1,
                    routing_key: 11,
                    exchange_ts: timestamp,
                    receive_ts: timestamp,
                    ..EventPublishMetadata::default()
                },
                trace: TraceContext::default(),
            })
            .unwrap();
        assert!(rx.try_recv().is_err());
        let b_payload = test_bbo_payload(22, 200, 201, 5, 6, timestamp);
        handler
            .handle(EventView {
                event_type: BBO_EVENT,
                schema_version: MARKET_EVENT_SCHEMA_VERSION,
                payload: &b_payload,
                metadata: EventPublishMetadata {
                    source_id: 2,
                    source_sequence: 1,
                    routing_key: 22,
                    exchange_ts: timestamp,
                    receive_ts: timestamp,
                    ..EventPublishMetadata::default()
                },
                trace: TraceContext::default(),
            })
            .unwrap();
        let published = [
            rx.recv_timeout(Duration::from_secs(1)).unwrap(),
            rx.recv_timeout(Duration::from_secs(1)).unwrap(),
        ];
        let events = published
            .into_iter()
            .map(|(payload, metadata)| {
                let event: OpportunityEventV1 = serde_json::from_slice(&payload).unwrap();
                assert_eq!(event.schema_version, OPPORTUNITY_SCHEMA_VERSION);
                assert_eq!(event.status, OpportunityStatus::Warming);
                assert_eq!(metadata.source_id, event_source_id);
                assert_eq!(metadata.source_sequence, event.event_sequence);
                event
            })
            .collect::<Vec<_>>();
        let long_b = events
            .iter()
            .find(|event| event.long_leg.source_key.as_ref() == "venue_b")
            .unwrap();
        assert_eq!(long_b.event_sequence, 2);
        assert_eq!(long_b.short_leg.source_key.as_ref(), "venue_a");
        assert_eq!(long_b.bbo_levels[0].bid_price_ticks, 200);
        assert_eq!(long_b.bbo_levels[1].bid_price_ticks, 100);
        assert_eq!(long_b.bbo_levels[0].price_tick.to_string(), "0.01");
        assert_eq!(long_b.watermarks[0].source_key.as_ref(), "venue_b");
        assert_eq!(long_b.watermarks[1].source_key.as_ref(), "venue_a");
        handler
            .handle(EventView {
                event_type: BBO_EVENT,
                schema_version: MARKET_EVENT_SCHEMA_VERSION,
                payload: &a_payload,
                metadata: EventPublishMetadata {
                    source_id: 1,
                    source_sequence: 0,
                    routing_key: 11,
                    exchange_ts: timestamp,
                    receive_ts: timestamp,
                    ..EventPublishMetadata::default()
                },
                trace: TraceContext::default(),
            })
            .unwrap();
        for _ in 0..2 {
            let (payload, metadata) = rx.recv_timeout(Duration::from_secs(1)).unwrap();
            let event: OpportunityEventV1 = serde_json::from_slice(&payload).unwrap();
            assert_eq!(event.status, OpportunityStatus::Invalidated);
            assert_eq!(
                event.reason_code.as_deref(),
                Some("missing_source_sequence")
            );
            assert_eq!(metadata.source_id, event_source_id);
            assert_eq!(metadata.source_sequence, event.event_sequence);
        }
        engine.stop().unwrap();
    }

    fn test_bbo_payload(
        asset_id: u32,
        bid_ticks: i64,
        ask_ticks: i64,
        bid_lots: i64,
        ask_lots: i64,
        timestamp: i64,
    ) -> Vec<u8> {
        let mut payload =
            vec![0_u8; MarketBatchHeaderV1::ENCODED_LEN + 2 * DepthItemV1::ENCODED_LEN];
        payload[0..4].copy_from_slice(&asset_id.to_le_bytes());
        payload[4..6].copy_from_slice(&4_u16.to_le_bytes());
        payload[8..10].copy_from_slice(&2_u16.to_le_bytes());
        payload[12..20].copy_from_slice(&1_u64.to_le_bytes());
        payload[36..44].copy_from_slice(&timestamp.to_le_bytes());
        payload[44..52].copy_from_slice(&timestamp.to_le_bytes());
        for (offset, side, ticks, lots) in [
            (52, 1_u8, bid_ticks, bid_lots),
            (76, 2_u8, ask_ticks, ask_lots),
        ] {
            payload[offset..offset + 8].copy_from_slice(&ticks.to_le_bytes());
            payload[offset + 8..offset + 16].copy_from_slice(&lots.to_le_bytes());
            payload[offset + 16] = side;
            payload[offset + 17] = 1;
        }
        payload
    }

    fn test_leg(source_key: &str, source_id: u32, asset_id: u32) -> LegState {
        let binding = binding(asset_id);
        let price_tick_as_f64 = binding.price_tick.as_f64();
        let base_per_lot_as_f64 =
            binding.quantity_lot.as_f64() * binding.contract_multiplier.as_f64();
        LegState {
            profile: LegProfile {
                source_key: Arc::from(source_key),
                source_id,
                source_definition_version: 1,
                handle: MarketSourceHandle {
                    source_id: titan_market_service::MarketSourceId(source_id),
                    generation: 1,
                },
                binding,
                price_tick_as_f64,
                base_per_lot_as_f64,
                economic_asset_key: Arc::from("BTC"),
                product_kind: ProductKind::LinearPerpetual,
                quote_currency: Arc::from("USDT"),
            },
            bbo: BboState::default(),
            last_sequence: 0,
            quality_reason: None,
        }
    }
}
