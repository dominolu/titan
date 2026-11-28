use std::{
    collections::VecDeque,
    fs,
    path::{Path, PathBuf},
    process::ExitCode,
};

use chrono::Utc;
use clap::{Parser, Subcommand};
use collector::book::{
    BlockKind, Feed, FeedMessage, GapReason, InstrumentType, Ladder, Level, MarketConfig,
    RecorderConfig, RecorderSettings, SegmentReader, Side, archive_daily, decode_data_payload,
    next_daily_archive, recover_segment, run_market,
};
use serde::Serialize;
use serde_json::Value;
use titan_market_service::MarketDataKind;
use tokio::sync::watch;

#[cfg(test)]
fn now_ns() -> i64 {
    Utc::now().timestamp_nanos_opt().unwrap_or_default()
}

/// A recorder market fed by the connector's market stream.
///
/// Every venue now arrives this way. The connector owns the socket, the sequence check, the depth
/// image and its alignment, so none of that exists here. The open interest poll is not a recorder
/// duty either: a venue that publishes it only over REST (Bybit, OKX, Hyperliquid) polls it inside
/// its connector stream, and one that publishes it on the socket needs no poll at all.
struct MarketStreamFeed {
    inner: collector::feed::connector::ConnectorFeed,
    /// Kept alive so the connector stream stops when this feed does.
    _stream: connector::market_stream::MarketStreamHandle,
    pending: VecDeque<FeedMessage>,
    cancel: watch::Receiver<bool>,
}

impl MarketStreamFeed {
    async fn connect(
        market: MarketConfig,
        settings: RecorderSettings,
        cancel: watch::Receiver<bool>,
    ) -> anyhow::Result<Self> {
        let (inner, sender) = collector::feed::connector::ConnectorFeed::channel(market.clone());
        let handle = start_market_stream(&market, &settings, sender).await?;
        Ok(Self {
            inner,
            _stream: handle,
            pending: VecDeque::new(),
            cancel,
        })
    }
}

impl Feed for MarketStreamFeed {
    async fn next(&mut self) -> Option<FeedMessage> {
        if let Some(message) = self.pending.pop_front() {
            return Some(message);
        }
        loop {
            if *self.cancel.borrow() {
                return None;
            }
            tokio::select! {
                changed = self.cancel.changed() => {
                    if changed.is_err() || *self.cancel.borrow() { return None; }
                }
                message = self.inner.next() => return message,
            }
        }
    }
}

/// Starts the connector stream for a market's venue and returns its handle.
///
/// Each venue's only recorder-specific choice is its configuration: the websocket and REST roots
/// for a test or alternative deployment, and the open interest poll a venue answers only over REST
/// (Bybit, OKX, Hyperliquid) — one cadence, from the recorder's own setting. The stream itself is
/// the connector's, so a venue that gains or changes a rule gains it here too.
async fn start_market_stream(
    market: &MarketConfig,
    settings: &RecorderSettings,
    sender: connector::connector::PublishSender,
) -> anyhow::Result<connector::market_stream::MarketStreamHandle> {
    use connector::market_stream as stream;
    let kinds = stream_kinds(market);
    let venue = market.venue.to_ascii_lowercase();
    let handle = if venue.starts_with("binance") {
        let mut config = stream::BinanceMarketStreamConfig::new(&market.symbol, kinds);
        if let Some(api) = binance_api_root(&market.venue) {
            config.api_url = api.to_owned();
        }
        if let Some(root) = binance_stream_root(&market.venue) {
            config.stream_url = root.to_owned();
        }
        config.depth_snapshot_limit = depth_snapshot_limit(settings.depth_levels);
        if market.instrument != InstrumentType::Spot && settings.oi_poll_ms > 0 {
            // Binance publishes open interest only over REST, so the connector polls it and
            // publishes the sample the recorder stores — as it does for the other venues.
            config = config.with_open_interest_interval(std::time::Duration::from_millis(
                u64::from(settings.oi_poll_ms),
            ));
        }
        stream::start_binance_market_stream(config, sender).await?
    } else if venue.starts_with("okx") {
        let mut config = stream::OkxMarketStreamConfig::new(&market.symbol, kinds);
        if market.instrument != InstrumentType::Spot && settings.oi_poll_ms > 0 {
            // OKX's open interest is a REST query; the connector owns the poll and publishes the
            // sample as `PublishEvent::OpenInterest`, the same record Bybit's poll produces.
            config = config.with_open_interest_interval(std::time::Duration::from_millis(
                u64::from(settings.oi_poll_ms),
            ));
        }
        stream::start_okx_market_stream(config, sender).await?
    } else if venue.starts_with("hyperliquid") {
        let mut config = stream::HyperliquidMarketStreamConfig::new(&market.symbol, kinds);
        if market.instrument != InstrumentType::Spot && settings.oi_poll_ms > 0 {
            // Hyperliquid's market stream has neither a funding nor an open interest channel:
            // one REST poll reads both from `metaAndAssetCtxs`.
            config = config.with_derivative_poll_interval(std::time::Duration::from_millis(
                u64::from(settings.oi_poll_ms),
            ));
        }
        stream::start_hyperliquid_market_stream(config, sender).await?
    } else if venue.starts_with("bybit") {
        let category = bybit_category(market)?;
        let mut config =
            stream::BybitMarketStreamConfig::new(category, &market.symbol, market.depth_available);
        if market.instrument != InstrumentType::Spot {
            // Bybit publishes open interest only over REST, so the poll that produces the recorded
            // `aux/kind=oi` rows is the connector's; one cadence, from the recorder's own setting.
            config = config.with_open_interest_interval(std::time::Duration::from_millis(
                u64::from(settings.oi_poll_ms),
            ));
        }
        stream::start_bybit_market_stream(config, sender).await?
    } else {
        return Err(anyhow::anyhow!("no connector market stream for {venue}"));
    };
    Ok(handle)
}

/// Which Bybit V5 product a recorder market belongs to.
///
/// Bybit names one protocol by category, and the venue string a recording uses already says which:
/// `bybit_spot`, `bybit_linear`, `bybit_inverse`, or a bare `bybit` for the linear perpetuals.
fn bybit_category(market: &MarketConfig) -> anyhow::Result<connector::bybit::BybitCategory> {
    use connector::bybit::BybitCategory;
    if market.instrument == InstrumentType::Spot {
        return Ok(BybitCategory::Spot);
    }
    let venue = market.venue.to_ascii_lowercase();
    if venue.contains("inverse") || venue.contains("coinm") {
        Ok(BybitCategory::Inverse)
    } else if venue.contains("linear") || venue.contains("perp") || venue.contains("future") {
        Ok(BybitCategory::Linear)
    } else {
        anyhow::bail!("Bybit derivative venue must identify linear or inverse category")
    }
}

/// The market data kinds this recorder market needs from the connector.
fn stream_kinds(market: &MarketConfig) -> Vec<MarketDataKind> {
    let mut kinds = vec![MarketDataKind::Depth, MarketDataKind::Trades];
    if market.instrument != InstrumentType::Spot {
        kinds.push(MarketDataKind::FundingRate);
    }
    kinds
}

/// The REST base for a Binance venue, when the venue is one the connector serves.
///
/// Spot and the two futures products are different markets that happen to share symbol names.
/// They are separate hosts: a spot market read from `fapi` is a perpetual recorded under a spot
/// label, which is what happened before spot had its own entry here.
fn binance_api_root(venue: &str) -> Option<&'static str> {
    match venue.to_ascii_lowercase().as_str() {
        "binancespot" | "binance_spot" => Some("https://api.binance.com"),
        "binance" | "binancefuturesum" | "binance_futures" => Some("https://fapi.binance.com"),
        "binancefuturescm" | "binance_coinm" => Some("https://dapi.binance.com"),
        _ => None,
    }
}

/// The websocket root for a Binance venue, when the venue is one the connector serves.
fn binance_stream_root(venue: &str) -> Option<&'static str> {
    match venue.to_ascii_lowercase().as_str() {
        "binancespot" | "binance_spot" => Some(connector::market_stream::BINANCE_SPOT_STREAM_ROOT),
        "binance" | "binancefuturesum" | "binance_futures" => {
            Some(connector::market_stream::BINANCE_FUTURES_STREAM_ROOT)
        }
        "binancefuturescm" | "binance_coinm" => Some("wss://dstream.binance.com"),
        _ => None,
    }
}

/// The depth snapshot limit the connector should request for a window of `depth_levels`.
fn depth_snapshot_limit(depth_levels: u16) -> u16 {
    match depth_levels {
        0..=5 => 5,
        6..=10 => 10,
        11..=20 => 20,
        21..=50 => 50,
        51..=100 => 100,
        101..=500 => 500,
        _ => 1000,
    }
}

#[cfg(test)]
mod quality_gate_tests {
    use super::*;

    #[test]
    fn formal_replay_requires_quality_and_rejects_fail_market() {
        let root = std::env::temp_dir().join(format!("titan-quality-gate-{}", now_ns()));
        let date = "2026-11-08";
        let segment_dir = root
            .join("book/venue=binance/instrument=spot/symbol=BTCUSDT")
            .join(format!("date={date}"));
        fs::create_dir_all(&segment_dir).unwrap();
        let segment = segment_dir.join("segment.tnmd");
        fs::write(&segment, []).unwrap();
        let report_dir = root.join("quality").join(format!("date={date}"));
        fs::create_dir_all(&report_dir).unwrap();
        let report_path = report_dir.join("quality.json");
        fs::write(
            &report_path,
            br#"{"status":"FAIL","markets":[{"symbol":"BTCUSDT","status":"FAIL"}]}"#,
        )
        .unwrap();
        assert!(quality_gate(&root, std::slice::from_ref(&segment), "BTCUSDT").is_err());
        fs::write(&report_path, br#"{"status":"PASS_WITH_WARNINGS","markets":[{"symbol":"BTCUSDT","status":"PASS_WITH_WARNINGS"}]}"#).unwrap();
        assert!(quality_gate(&root, std::slice::from_ref(&segment), "BTCUSDT").is_ok());
        fs::write(
            &report_path,
            br#"{"status":"PASS","markets":[{"symbol":"BTCUSDT","status":"PASS"}]}"#,
        )
        .unwrap();
        assert!(quality_gate(&root, std::slice::from_ref(&segment), "BTCUSDT").is_ok());
        fs::remove_dir_all(root).unwrap();
    }
}

#[derive(Parser)]
#[command(name = "book", version, about = "Market data book tools")]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Validate a recorder configuration. Feed adapters are selected by the
    /// collector runtime and cannot be inferred from a TOML file alone.
    Record {
        #[arg(long)]
        config: PathBuf,
    },
    /// Check every book segment under a recording root.
    Verify {
        #[arg(long)]
        root: PathBuf,
        #[arg(long)]
        date: Option<String>,
        #[arg(long)]
        market: Option<String>,
    },
    /// Rebuild a segment's sidecar index and truncate an incomplete tail.
    Repair {
        #[arg(long)]
        segment: PathBuf,
    },
    /// Emit a compact integrity summary for a date.
    Quality {
        #[arg(long)]
        root: PathBuf,
        #[arg(long)]
        date: String,
        /// Recorder config whose REST validation sample threshold applies to this report.
        #[arg(long)]
        config: PathBuf,
    },
    /// Read blocks from matching segments, optionally bounded by exchange time.
    Replay {
        #[arg(long)]
        root: PathBuf,
        #[arg(long)]
        market: String,
        #[arg(long)]
        from: Option<i64>,
        #[arg(long)]
        to: Option<i64>,
        #[arg(long, value_enum, default_value = "skip")]
        gap_policy: GapPolicy,
        /// Bypass the quality gate for diagnostics only.
        #[arg(long)]
        diagnostic: bool,
    },
    /// Package one UTC date of recorded data into a single zip with manifest.
    Archive {
        #[arg(long)]
        root: PathBuf,
        /// UTC date, YYYY-MM-DD.
        #[arg(long)]
        date: String,
        /// Archive directory (default: <root>/archives).
        #[arg(long)]
        archive_dir: Option<PathBuf>,
        /// Delete archived data files after verification (quality reports kept).
        #[arg(long)]
        prune: bool,
        /// Replace an existing archive for the same date.
        #[arg(long)]
        overwrite: bool,
    },
}

#[derive(Serialize)]
struct SegmentSummary {
    file: String,
    #[serde(skip)]
    path: PathBuf,
    market_key: String,
    market_id: u32,
    venue_id: u16,
    symbol: String,
    feed_mode: String,
    depth_requested: u16,
    depth_available: u16,
    grid_ms: u16,
    start_exch_ns: i64,
    end_exch_ns: i64,
    blocks: usize,
    readable: usize,
    corrupt: usize,
    gaps: usize,
    precision_rejects: u64,
    gap_ms: u64,
    truncated_tail: bool,
    #[serde(skip)]
    gap_durations_ms: Vec<u64>,
}

#[derive(Serialize)]
struct QualitySummary {
    status: &'static str,
    segments: usize,
    blocks: usize,
    readable: usize,
    corrupt: usize,
    events: collector::file::EventIntegrityReport,
    markets: Vec<MarketQualitySummary>,
}

#[derive(Serialize)]
struct MarketQualitySummary {
    market: String,
    market_id: u32,
    venue_id: u16,
    symbol: String,
    instrument_type: String,
    feed_mode: String,
    segment_count: usize,
    gap_count: usize,
    gap_ms: u64,
    gap_ms_ratio: f64,
    top_gaps: Vec<u64>,
    bad_blocks: usize,
    truncated_segments: usize,
    seq_check: &'static str,
    trade_count: u64,
    trade_truncated_tail: bool,
    aux_oi_samples: u64,
    aux_funding_samples: u64,
    aux_liquidation_count: u64,
    aux_unsupported: Vec<&'static str>,
    oi_max_age_ms: Option<i64>,
    funding_last_age_ms: Option<i64>,
    depth_requested: u16,
    depth_available: u16,
    depth_recorded: u16,
    block_diff_mismatches: usize,
    precision_rejects: Option<u64>,
    precision_reject_ratio: Option<f64>,
    lag_p50_us: Option<i64>,
    lag_p95_us: Option<i64>,
    lag_p99_us: Option<i64>,
    changes_per_slot_p50: Option<u64>,
    changes_per_slot_p95: Option<u64>,
    aux_sources: Vec<&'static str>,
    status: &'static str,
    warnings: Vec<String>,
    failures: Vec<String>,
}

#[derive(Serialize)]
struct ReplaySummary {
    market: String,
    gap_policy: GapPolicy,
    blocks: usize,
    records: usize,
    changes: usize,
    gaps: usize,
    corrupt_blocks: usize,
    gap_events: Vec<GapSummary>,
    best_bid_tick: Option<i64>,
    best_ask_tick: Option<i64>,
}

#[derive(Clone, Copy, Debug, clap::ValueEnum, Serialize)]
#[serde(rename_all = "snake_case")]
enum GapPolicy {
    Error,
    Skip,
    FastForward,
}

#[derive(Serialize)]
struct GapSummary {
    start_exch_ns: Option<i64>,
    end_exch_ns: Option<i64>,
    reason: u16,
    last_seq: u64,
    next_seq: u64,
}

#[tokio::main]
async fn main() -> ExitCode {
    // The transport reports what a connection does through `tracing`; without a subscriber those
    // reports go nowhere, which is how a stream that kept being refused stayed invisible.
    // `RUST_LOG` selects the level: the transport reports what a connection does through
    // `tracing`, and a recorder troubleshooting a feed needs the debug lines it used to drop.
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_target(false)
        .with_env_filter(filter)
        .try_init();
    match run(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err((code, message)) => {
            eprintln!("{message}");
            ExitCode::from(code)
        }
    }
}

async fn run(args: Args) -> Result<(), (u8, String)> {
    match args.command {
        Command::Record { config } => {
            let text = fs::read_to_string(config).map_err(io_error)?;
            let config = RecorderConfig::parse(&text).map_err(|e| (2, e.to_string()))?;
            run_record(config).await
        }
        Command::Repair { segment } => {
            let report = recover_segment(&segment).map_err(io_error)?;
            println!("{}", serde_json::to_string(&report).map_err(json_error)?);
            Ok(())
        }
        Command::Verify { root, date, market } => {
            let reports = inspect(&root, date.as_deref(), market.as_deref())?;
            let events =
                collector::file::inspect_market_events(&root, date.as_deref()).map_err(io_error)?;
            let bad = reports.iter().any(|r| r.corrupt > 0)
                || events.truncated_files > 0
                || events.invalid_records > 0
                || events.mismatched_summaries > 0;
            let report = serde_json::json!({"book_segments": reports, "events": events});
            println!("{}", serde_json::to_string(&report).map_err(json_error)?);
            if bad {
                Err((3, "book verification found corrupt blocks".into()))
            } else {
                Ok(())
            }
        }
        Command::Quality { root, date, config } => {
            chrono::NaiveDate::parse_from_str(&date, "%Y-%m-%d")
                .map_err(|_| (2, "date must use YYYY-MM-DD".into()))?;
            // The config is still validated so a bad file is reported here rather than later.
            let text = fs::read_to_string(config).map_err(io_error)?;
            RecorderConfig::parse(&text).map_err(|error| (2, error.to_string()))?;
            let reports = inspect(&root, Some(&date), None)?;
            let events =
                collector::file::inspect_market_events(&root, Some(&date)).map_err(io_error)?;
            let blocks = reports.iter().map(|r| r.blocks).sum();
            let readable = reports.iter().map(|r| r.readable).sum();
            let corrupt = reports.iter().map(|r| r.corrupt).sum();
            let markets = build_quality_markets(&reports, &events, &date);
            let status = if markets.iter().any(|market| market.status == "FAIL") {
                "FAIL"
            } else if markets
                .iter()
                .any(|market| market.status == "PASS_WITH_WARNINGS")
                || events.truncated_files > 0
                || events.invalid_records > 0
                || events.mismatched_summaries > 0
            {
                "PASS_WITH_WARNINGS"
            } else {
                "PASS"
            };
            let report = QualitySummary {
                status,
                segments: reports.len(),
                blocks,
                readable,
                corrupt,
                events: events.clone(),
                markets,
            };
            let report_bytes = serde_json::to_vec_pretty(&report).map_err(json_error)?;
            let output_dir = root.join("quality").join(format!("date={date}"));
            fs::create_dir_all(&output_dir).map_err(io_error)?;
            let temporary = output_dir.join("quality.json.tmp");
            let output = output_dir.join("quality.json");
            let mut file = fs::File::create(&temporary).map_err(io_error)?;
            use std::io::Write;
            file.write_all(&report_bytes).map_err(io_error)?;
            file.write_all(b"\n").map_err(io_error)?;
            file.sync_all().map_err(io_error)?;
            fs::rename(temporary, &output).map_err(io_error)?;
            fs::File::open(&output_dir)
                .and_then(|directory| directory.sync_all())
                .map_err(io_error)?;
            println!("{}", serde_json::to_string(&report).map_err(json_error)?);
            if status == "FAIL" {
                Err((3, format!("quality status is {status}")))
            } else {
                Ok(())
            }
        }
        Command::Archive {
            root,
            date,
            archive_dir,
            prune,
            overwrite,
        } => {
            let report = archive_daily(&root, &date, archive_dir.as_deref(), prune, overwrite)
                .map_err(|error| (4, error.to_string()))?;
            println!("{}", serde_json::to_string(&report).map_err(json_error)?);
            Ok(())
        }
        Command::Replay {
            root,
            market,
            from,
            to,
            gap_policy,
            diagnostic,
        } => {
            let reports = inspect(&root, None, Some(&market))?;
            let paths = matching_paths(&root, None, Some(&market)).map_err(io_error)?;
            if !diagnostic {
                quality_gate(&root, &paths, &market)?;
            }
            let mut count = 0usize;
            let mut records = 0usize;
            let mut changes = 0usize;
            let mut gaps = 0usize;
            let mut corrupt_blocks = 0usize;
            let mut gap_events = Vec::new();
            let mut ladder = Ladder::default();
            for path in paths {
                let reader = SegmentReader::open(&path).map_err(io_error)?;
                for i in 0..reader.block_count() {
                    let block = match reader.read_block(i) {
                        Ok(v) => v,
                        Err(_) => {
                            corrupt_blocks += 1;
                            gaps += 1;
                            gap_events.push(GapSummary {
                                start_exch_ns: None,
                                end_exch_ns: None,
                                reason: GapReason::CorruptBlock as u16,
                                last_seq: 0,
                                next_seq: 0,
                            });
                            if matches!(gap_policy, GapPolicy::Error) {
                                return Err((3, "replay encountered a corrupt block".into()));
                            }
                            continue;
                        }
                    };
                    if from.is_some_and(|t| block.header.block_end_exch_ns < t)
                        || to.is_some_and(|t| block.header.block_start_exch_ns > t)
                    {
                        continue;
                    }
                    count += 1;
                    if block.header.kind == BlockKind::Gap {
                        gaps += 1;
                        gap_events.push(GapSummary {
                            start_exch_ns: Some(block.header.block_start_exch_ns),
                            end_exch_ns: Some(block.header.block_end_exch_ns),
                            reason: block.header.control_reason,
                            last_seq: block.header.control_last_seq,
                            next_seq: block.header.control_next_seq,
                        });
                        if matches!(gap_policy, GapPolicy::Error) {
                            return Err((3, "replay encountered a recorded gap".into()));
                        }
                        continue;
                    }
                    let payload = decode_data_payload(&block).map_err(io_error)?;
                    ladder =
                        Ladder::from_snapshot(&payload.bids, &payload.asks).map_err(io_error)?;
                    records += payload.records.len();
                    for record in payload.records {
                        changes += record.changes.len();
                        ladder.apply(&record.changes).map_err(io_error)?;
                    }
                }
            }
            if reports.is_empty() {
                return Err((2, "no matching book segments".into()));
            }
            let summary = ReplaySummary {
                market,
                gap_policy,
                blocks: count,
                records,
                changes,
                gaps,
                corrupt_blocks,
                gap_events,
                best_bid_tick: ladder.best_bid().map(|level| level.tick),
                best_ask_tick: ladder.best_ask().map(|level| level.tick),
            };
            println!("{}", serde_json::to_string(&summary).map_err(json_error)?);
            Ok(())
        }
    }
}

fn build_quality_markets(
    segments: &[SegmentSummary],
    events: &collector::file::EventIntegrityReport,
    date: &str,
) -> Vec<MarketQualitySummary> {
    let mut grouped: std::collections::BTreeMap<&str, Vec<&SegmentSummary>> =
        std::collections::BTreeMap::new();
    for segment in segments {
        grouped
            .entry(&segment.market_key)
            .or_default()
            .push(segment);
    }
    let Ok(day) = chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d") else {
        return Vec::new();
    };
    let day_end_ns = day
        .succ_opt()
        .and_then(|next| next.and_hms_opt(0, 0, 0))
        .map(|dt| dt.and_utc().timestamp_nanos_opt().unwrap_or_default())
        .unwrap_or_default();
    grouped
        .into_iter()
        .filter_map(|(key, parts)| {
            let first = *parts.first()?;
            let mut warnings = Vec::new();
            let mut failures = Vec::new();
            let mut gaps = 0usize;
            let mut gap_ms = 0u64;
            let mut bad_blocks = 0usize;
            let mut truncated_segments = 0usize;
            let mut total_ms = 0u64;
            let mut total_slots = 0u64;
            let mut top_gaps = Vec::new();
            let mut block_diff_mismatches = 0usize;
            let mut sequence_failures = 0usize;
            let mut lags_us = Vec::new();
            let mut changes_per_slot = Vec::new();
            let mut precision_rejects = 0u64;
            for part in &parts {
                gaps += part.gaps;
                precision_rejects = precision_rejects.saturating_add(part.precision_rejects);
                gap_ms = gap_ms.saturating_add(part.gap_ms);
                bad_blocks += part.corrupt;
                truncated_segments += usize::from(part.truncated_tail);
                let part_ms =
                    part.end_exch_ns.saturating_sub(part.start_exch_ns).max(0) as u64 / 1_000_000;
                total_ms = total_ms.saturating_add(part_ms);
                total_slots = total_slots.saturating_add(
                    (part_ms / u64::from(part.grid_ms.max(1))).max(if part_ms > 0 { 1 } else { 0 }),
                );
                top_gaps.extend(part.gap_durations_ms.iter().copied());
                block_diff_mismatches += block_diff_mismatches_in_segment(part);
                if part.feed_mode == "diff" {
                    sequence_failures += sequence_failures_in_segment(part);
                }
                collect_slot_metrics(part, &mut lags_us, &mut changes_per_slot);
            }
            top_gaps.sort_unstable_by(|a, b| b.cmp(a));
            top_gaps.truncate(10);
            if gaps > 0 {
                warnings.push("gap_present".into());
            }
            if bad_blocks > 0 {
                warnings.push("bad_blocks".into());
            }
            if truncated_segments > 0 {
                warnings.push("truncated_segment_tail".into());
            }
            if first.feed_mode == "snapshot" {
                warnings.push("snapshot_feed_has_no_native_sequence".into());
            }
            if first.depth_available < first.depth_requested {
                warnings.push("depth_below_requested".into());
            }
            if precision_rejects > 0 {
                warnings.push("precision_reject_present".into());
            }
            if block_diff_mismatches > 0 {
                failures.push("block_snapshot_diff_mismatch".into());
            }
            if sequence_failures > 0 {
                failures.push("native_sequence_discontinuity".into());
            }
            if total_ms > 0 && gap_ms > total_ms {
                warnings.push("gap_duration_exceeds_observed_span".into());
            }

            let event = events.markets.get(key).cloned().unwrap_or_default();
            let mut oi_timestamps = event.oi_timestamps_ns.clone();
            oi_timestamps.sort_unstable();
            let oi_max_interval_ms = oi_timestamps
                .windows(2)
                .map(|window| window[1].saturating_sub(window[0]).max(0) / 1_000_000)
                .max()
                .unwrap_or(0)
                .max(
                    event
                        .oi_latest_ts_ns
                        .map(|ts| day_end_ns.saturating_sub(ts).max(0) / 1_000_000)
                        .unwrap_or(0),
                );
            let instrument_type = key
                .split('/')
                .nth(1)
                .and_then(|component| component.strip_prefix("instrument="))
                .unwrap_or("unknown");
            let is_contract = instrument_type != "spot";
            if event.trade_count == 0 {
                failures.push("trade_missing_for_day".into());
            }
            if event.trade_truncated_tail {
                warnings.push("trade_truncated_tail".into());
            }
            let venue = key.split('/').next().unwrap_or_default();
            let hl_liquidation_unsupported = venue.contains("hyperliquid");
            let aux_unsupported = if is_contract && hl_liquidation_unsupported {
                warnings.push("liquidation_source_unsupported".into());
                vec!["liquidation"]
            } else {
                Vec::new()
            };
            if is_contract && event.aux_liquidation_count == 0 && !hl_liquidation_unsupported {
                warnings.push("no_liquidation_events_or_stream_evidence".into());
            }
            if events.missing_summaries > 0 {
                warnings.push("event_summary_missing".into());
            }
            if events.truncated_files > 0 || events.invalid_records > 0 {
                warnings.push("event_integrity_issue".into());
            }
            if events.mismatched_summaries > 0 {
                warnings.push("event_summary_mismatch".into());
            }
            if is_contract && event.aux_oi_samples == 0 {
                failures.push("open_interest_missing_for_day".into());
            }
            if is_contract && event.aux_funding_samples == 0 {
                failures.push("funding_missing_for_day".into());
            }
            if lags_us.is_empty() {
                warnings.push("latency_metrics_unavailable".into());
            }

            let instrument_path = key.split('/').nth(1).unwrap_or_default();
            let instrument_type = instrument_path
                .strip_prefix("instrument=")
                .unwrap_or(instrument_type)
                .to_owned();
            let status = if !failures.is_empty() {
                "FAIL"
            } else if !warnings.is_empty() {
                "PASS_WITH_WARNINGS"
            } else {
                "PASS"
            };
            let latest_oi_age = (event.aux_oi_samples > 0).then_some(oi_max_interval_ms);
            let latest_funding_age = event
                .funding_latest_ts_ns
                .map(|ts| day_end_ns.saturating_sub(ts).max(0) / 1_000_000);
            let slot_count = total_slots.max(changes_per_slot.len() as u64);
            Some(MarketQualitySummary {
                market: key.to_owned(),
                market_id: first.market_id,
                venue_id: first.venue_id,
                symbol: first.symbol.clone(),
                instrument_type,
                feed_mode: first.feed_mode.clone(),
                segment_count: parts.len(),
                gap_count: gaps,
                gap_ms,
                gap_ms_ratio: if total_ms == 0 {
                    0.0
                } else {
                    gap_ms as f64 / total_ms as f64
                },
                top_gaps,
                bad_blocks,
                truncated_segments,
                seq_check: if first.feed_mode == "snapshot" {
                    "none"
                } else if sequence_failures > 0 {
                    "failed"
                } else {
                    "monotonic_only"
                },
                trade_count: event.trade_count,
                trade_truncated_tail: event.trade_truncated_tail,
                aux_oi_samples: event.aux_oi_samples,
                aux_funding_samples: event.aux_funding_samples,
                aux_liquidation_count: event.aux_liquidation_count,
                aux_unsupported,
                oi_max_age_ms: latest_oi_age,
                funding_last_age_ms: latest_funding_age,
                depth_requested: first.depth_requested,
                depth_available: first.depth_available,
                depth_recorded: first.depth_requested.min(first.depth_available),
                block_diff_mismatches,
                precision_rejects: Some(precision_rejects),
                precision_reject_ratio: Some(if slot_count == 0 {
                    0.0
                } else {
                    precision_rejects as f64 / slot_count as f64
                }),
                lag_p50_us: percentile(&mut lags_us.clone(), 50),
                lag_p95_us: percentile(&mut lags_us.clone(), 95),
                lag_p99_us: percentile(&mut lags_us, 99),
                changes_per_slot_p50: percentile_u64(&mut changes_per_slot.clone(), 50),
                changes_per_slot_p95: percentile_u64(&mut changes_per_slot, 95),
                aux_sources: [
                    (event.aux_stream_samples > 0, "stream"),
                    (event.aux_rest_samples > 0, "rest"),
                ]
                .into_iter()
                .filter_map(|(present, source)| present.then_some(source))
                .collect(),
                status,
                warnings,
                failures,
            })
        })
        .collect()
}

fn quality_gate(root: &Path, paths: &[PathBuf], market: &str) -> Result<(), (u8, String)> {
    let mut dates = std::collections::BTreeSet::new();
    for path in paths {
        for component in path.components() {
            if let Some(date) = component
                .as_os_str()
                .to_str()
                .and_then(|s| s.strip_prefix("date="))
            {
                dates.insert(date.to_owned());
            }
        }
    }
    if dates.is_empty() {
        return Err((3, "quality gate cannot determine recording dates".into()));
    }
    for date in dates {
        let report_path = root
            .join("quality")
            .join(format!("date={date}"))
            .join("quality.json");
        let bytes = fs::read(&report_path)
            .map_err(|_| (3, "quality report is required before replay".into()))?;
        let report: Value =
            serde_json::from_slice(&bytes).map_err(|_| (3, "quality report is invalid".into()))?;
        let global_status = report.get("status").and_then(Value::as_str);
        if !matches!(global_status, Some("PASS" | "PASS_WITH_WARNINGS" | "FAIL")) {
            return Err((3, format!("quality report status is invalid on {date}")));
        }
        let global_fail = global_status == Some("FAIL");
        let market_entries = report
            .get("markets")
            .and_then(Value::as_array)
            .ok_or_else(|| (3, "quality report has no market list".into()))?;
        let matching: Vec<_> = market_entries
            .iter()
            .filter(|entry| entry.get("symbol").and_then(Value::as_str) == Some(market))
            .collect();
        let market_fail = matching.is_empty()
            || matching.iter().any(|entry| {
                !matches!(
                    entry.get("status").and_then(Value::as_str),
                    Some("PASS" | "PASS_WITH_WARNINGS")
                )
            });
        if global_fail || market_fail {
            return Err((3, format!("market {market} has FAIL quality on {date}")));
        }
    }
    Ok(())
}

fn block_diff_mismatches_in_segment(segment: &SegmentSummary) -> usize {
    let Ok(reader) = SegmentReader::open(&segment.path) else {
        return 0;
    };
    let mut previous: Option<(Vec<Level>, Vec<Level>)> = None;
    let mut mismatches = 0;
    for index in 0..reader.block_count() {
        let Ok(block) = reader.read_block(index) else {
            continue;
        };
        if block.header.kind == BlockKind::Gap {
            previous = None;
            continue;
        }
        let Ok(payload) = decode_data_payload(&block) else {
            continue;
        };
        if let Some((bids, asks)) = &previous
            && (bids != &payload.bids || asks != &payload.asks)
        {
            mismatches += 1;
        }
        let Ok(mut ladder) = Ladder::from_snapshot(&payload.bids, &payload.asks) else {
            continue;
        };
        let mut valid = true;
        for record in &payload.records {
            if ladder.apply(&record.changes).is_err() {
                valid = false;
                break;
            }
        }
        if valid {
            previous = Some((
                ladder.top_n(Side::Bid, usize::from(reader.header.depth_available)),
                ladder.top_n(Side::Ask, usize::from(reader.header.depth_available)),
            ));
        } else {
            previous = None;
        }
    }
    mismatches
}

fn collect_slot_metrics(segment: &SegmentSummary, lags: &mut Vec<i64>, changes: &mut Vec<u64>) {
    let Ok(reader) = SegmentReader::open(&segment.path) else {
        return;
    };
    for index in 0..reader.block_count() {
        let Ok(block) = reader.read_block(index) else {
            continue;
        };
        if block.header.kind != BlockKind::Data {
            continue;
        }
        let Ok(payload) = decode_data_payload(&block) else {
            continue;
        };
        for record in payload.records {
            lags.push(i64::from(record.local_lag_us));
            changes.push(record.changes.len() as u64);
        }
    }
}

fn percentile(values: &mut [i64], percentile: usize) -> Option<i64> {
    if values.is_empty() {
        return None;
    }
    values.sort_unstable();
    let index = (values.len() - 1) * percentile / 100;
    values.get(index).copied()
}

fn percentile_u64(values: &mut [u64], percentile: usize) -> Option<u64> {
    if values.is_empty() {
        return None;
    }
    values.sort_unstable();
    let index = (values.len() - 1) * percentile / 100;
    values.get(index).copied()
}

fn sequence_failures_in_segment(segment: &SegmentSummary) -> usize {
    let Ok(reader) = SegmentReader::open(&segment.path) else {
        return 0;
    };
    let mut previous: Option<u64> = None;
    let mut failures = 0;
    for index in 0..reader.block_count() {
        let Ok(block) = reader.read_block(index) else {
            continue;
        };
        if block.header.kind == BlockKind::Gap {
            previous = None;
            continue;
        }
        let Ok(payload) = decode_data_payload(&block) else {
            continue;
        };
        let mut sequence = previous.unwrap_or(block.header.seq_base);
        for record in &payload.records {
            if record.seq_first_prev_delta == u32::MAX || record.seq_last_delta == u32::MAX {
                failures += 1;
                continue;
            }
            let Some(predecessor) = block
                .header
                .seq_base
                .checked_add(u64::from(record.seq_first_prev_delta))
            else {
                failures += 1;
                continue;
            };
            let Some(last) = block
                .header
                .seq_base
                .checked_add(u64::from(record.seq_last_delta))
            else {
                failures += 1;
                continue;
            };
            // Slot records omit empty/no-change windows, so the next stored
            // predecessor may advance past the prior stored sequence. Gaps
            // between native updates are checked by the feed adapter before
            // records reach this scanner; the persisted sparse chain can only
            // prove monotonicity.
            if predecessor < sequence || last < predecessor {
                failures += 1;
            }
            sequence = last;
        }
        if block.header.seq_last_processed_delta != u32::MAX {
            let Some(last) = block
                .header
                .seq_base
                .checked_add(u64::from(block.header.seq_last_processed_delta))
            else {
                failures += 1;
                continue;
            };
            if !payload.records.is_empty() && last < sequence {
                failures += 1;
            }
            previous = Some(last);
        }
    }
    failures
}

async fn run_record(config: RecorderConfig) -> Result<(), (u8, String)> {
    // One writer per data directory. Two recorders on the same root interleave gzip members in the
    // same hour files: on the live node an orphaned instance and the service-managed one both wrote
    // the same files, and the result decodes only up to the first interleaving. The lock is held
    // for the life of the process and released by the kernel if it dies.
    let _writer_lock = DataDirectoryLock::acquire(&config.recorder.root)
        .map_err(|error| (2, format!("refusing to record: {error}")))?;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut tasks = tokio::task::JoinSet::new();
    let mut markets_remaining = config.markets.len();
    if config.recorder.daily_archive {
        let root = config.recorder.root.clone();
        let prune = config.recorder.daily_archive_prune;
        let grace = config.recorder.daily_archive_grace_secs;
        let cancel = shutdown_rx.clone();
        tasks.spawn(async move {
            daily_archive_loop(root, grace, prune, cancel).await;
            Ok::<(), String>(())
        });
    }
    for market in config.markets.clone() {
        let settings = config.recorder.clone();
        let meta = config.market_meta(&market);
        let root = settings.root.clone();
        let venue = market.venue.clone();
        let instrument = match market.instrument {
            InstrumentType::Spot => "spot",
            InstrumentType::Perpetual => "perpetual",
            InstrumentType::Future => "future",
        }
        .to_owned();
        let cancel = shutdown_rx.clone();
        tasks.spawn(async move {
            let venue_key = market.venue.to_ascii_lowercase();
            let supported = venue_key.starts_with("binance")
                || venue_key.starts_with("okx")
                || venue_key.starts_with("bybit")
                || venue_key.starts_with("hyperliquid");
            if !supported {
                return Err("unsupported market venue".to_owned());
            }
            if venue_key.starts_with("hyperliquid")
                && market.feed_mode != collector::book::FeedMode::Snapshot
            {
                return Err("Hyperliquid l2Book requires snapshot feed mode".to_owned());
            }
            // One feed for every venue: the connector's stream, plus the REST open interest poll
            // the connector does not own for a venue that needs it.
            let feed = MarketStreamFeed::connect(market.clone(), settings.clone(), cancel)
                .await
                .map_err(|error| format!("could not initialize {venue_key} feed: {error}"))?;
            run_market(meta, &root, &venue, &instrument, &settings, feed)
                .await
                .map_err(|error| {
                    tracing::error!(%venue, %instrument, %error, "market recorder stopped");
                    format!("market recorder stopped after a data or I/O error: {error}")
                })
        });
    }
    // A service stop is a SIGTERM, not a Ctrl-C. Handling only `ctrl_c()` meant `systemctl
    // stop`/`restart` killed the recorder outright: every market's hour file was left with its
    // last gzip member open (a bare header, no end-of-stream marker), no summary was written, and
    // the rest of the hour could never be appended to. `restart` is how this recorder is
    // redeployed, so that path has to be a clean shutdown.
    let mut terminate = termination_signal().map_err(io_error)?;
    loop {
        tokio::select! {
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(io_error)?;
                let _ = shutdown_tx.send(true);
                while let Some(result) = tasks.join_next().await {
                    result.map_err(|_| (4, "market recorder task failed".into()))?
                        .map_err(|message| (4, message))?;
                }
                return Ok(());
            }
            // `recv` yields `None` only when the signal stream ends, which is also a stop.
            _ = terminate.recv() => {
                let _ = shutdown_tx.send(true);
                while let Some(result) = tasks.join_next().await {
                    result.map_err(|_| (4, "market recorder task failed".into()))?
                        .map_err(|message| (4, message))?;
                }
                return Ok(());
            }
            result = tasks.join_next() => match result {
                Some(Ok(Ok(()))) => {
                    markets_remaining = markets_remaining.saturating_sub(1);
                    if markets_remaining == 0 {
                        let _ = shutdown_tx.send(true);
                        while tasks.join_next().await.is_some() {}
                        return Ok(());
                    }
                    continue;
                }
                Some(Ok(Err(message))) => {
                    let _ = shutdown_tx.send(true);
                    while tasks.join_next().await.is_some() {}
                    return Err((4, message));
                }
                Some(Err(_)) => {
                    let _ = shutdown_tx.send(true);
                    while tasks.join_next().await.is_some() {}
                    return Err((4, "market recorder task failed".into()));
                }
                None => return Ok(()),
            }
        }
    }
}

async fn daily_archive_loop(
    root: PathBuf,
    grace_secs: u64,
    prune: bool,
    mut cancel: watch::Receiver<bool>,
) {
    // Best-effort catch-up if the process starts after the previous midnight.
    if let Some(date) = Utc::now().date_naive().pred_opt() {
        archive_previous_date(&root, &date.to_string(), prune, true).await;
    }
    loop {
        let (wake, date) = next_daily_archive(Utc::now(), grace_secs);
        let wait = (wake - Utc::now())
            .to_std()
            .unwrap_or(std::time::Duration::from_secs(1));
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            changed = cancel.changed() => {
                if changed.is_err() || *cancel.borrow() {
                    return;
                }
            }
        }
        archive_previous_date(&root, &date.to_string(), prune, false).await;
    }
}

async fn archive_previous_date(root: &Path, date: &str, prune: bool, quiet: bool) {
    let root = root.to_path_buf();
    let archive_date = date.to_owned();
    let label = archive_date.clone();
    let result = tokio::task::spawn_blocking(move || {
        archive_daily(&root, &archive_date, None, prune, false)
    })
    .await;
    match result {
        Ok(Ok(report)) => eprintln!(
            "daily archive {}: files={} bytes={} sha256={} path={}",
            report.date,
            report.file_count,
            report.archive_bytes,
            report.archive_sha256,
            report.archive_path.display()
        ),
        Ok(Err(collector::book::ArchiveError::Empty(_)))
        | Ok(Err(collector::book::ArchiveError::Exists(_))) => {
            if !quiet {
                eprintln!("daily archive {label}: no data or archive already exists");
            }
        }
        Ok(Err(error)) => eprintln!("daily archive {label} failed: {error}"),
        Err(_) => eprintln!("daily archive {label} task failed"),
    }
}

fn inspect(
    root: &Path,
    date: Option<&str>,
    market: Option<&str>,
) -> Result<Vec<SegmentSummary>, (u8, String)> {
    matching_paths(root, date, market)
        .map_err(io_error)?
        .into_iter()
        .map(|path| {
            let reader = SegmentReader::open(&path).map_err(io_error)?;
            let blocks = reader.block_count();
            let mut readable = 0;
            let mut gaps = 0;
            let mut precision_rejects = 0u64;
            let mut gap_ms = 0u64;
            let mut gap_durations_ms = Vec::new();
            for i in 0..blocks {
                if let Ok(block) = reader.read_block(i) {
                    if block.header.kind != BlockKind::Data || decode_data_payload(&block).is_ok() {
                        readable += 1;
                    }
                    if block.header.kind == BlockKind::Gap {
                        gaps += 1;
                        if block.header.control_reason == GapReason::Precision as u16 {
                            precision_rejects = precision_rejects.saturating_add(1);
                        }
                        let duration_ms = block
                            .header
                            .block_end_exch_ns
                            .saturating_sub(block.header.block_start_exch_ns)
                            .max(0) as u64
                            / 1_000_000;
                        gap_ms = gap_ms.saturating_add(duration_ms);
                        gap_durations_ms.push(duration_ms);
                    }
                }
            }
            let directory = path
                .parent()
                .ok_or_else(|| (4, "segment path has no parent".to_owned()))?;
            let market_key = directory
                .parent()
                .and_then(|symbol_dir| {
                    let instrument_dir = symbol_dir.parent()?;
                    let venue_dir = instrument_dir.parent()?;
                    Some(format!(
                        "{}/{}/{}",
                        venue_dir.file_name()?.to_string_lossy(),
                        instrument_dir.file_name()?.to_string_lossy(),
                        symbol_dir.file_name()?.to_string_lossy(),
                    ))
                })
                .unwrap_or_default();
            Ok(SegmentSummary {
                file: path
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .into_owned(),
                path,
                market_key,
                market_id: reader.header.market_id,
                venue_id: reader.header.venue_id,
                symbol: reader.header.symbol.clone(),
                feed_mode: match reader.header.feed_mode {
                    collector::book::FeedMode::Diff => "diff",
                    collector::book::FeedMode::Snapshot => "snapshot",
                }
                .to_owned(),
                depth_requested: reader.header.depth_requested,
                depth_available: reader.header.depth_available,
                grid_ms: reader.header.grid_ms,
                start_exch_ns: reader.header.segment_start_exch_ns,
                end_exch_ns: reader.header.segment_end_exch_ns,
                blocks,
                readable,
                corrupt: blocks - readable,
                gaps,
                precision_rejects,
                gap_ms,
                truncated_tail: reader.truncated_tail(),
                gap_durations_ms,
            })
        })
        .collect()
}

fn matching_paths(
    root: &Path,
    date: Option<&str>,
    market: Option<&str>,
) -> std::io::Result<Vec<PathBuf>> {
    let mut pending = vec![root.to_path_buf()];
    let mut found = Vec::new();
    while let Some(path) = pending.pop() {
        let entries = match fs::read_dir(&path) {
            Ok(v) => v,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        for entry in entries {
            let entry = entry?;
            let child = entry.path();
            if child.is_dir() {
                pending.push(child);
                continue;
            }
            if child.extension().is_some_and(|x| x == "tnmd")
                && date.is_none_or(|d| child.to_string_lossy().contains(&format!("date={d}")))
                && market.is_none_or(|m| child.to_string_lossy().contains(&format!("symbol={m}")))
            {
                found.push(child);
            }
        }
    }
    found.sort();
    Ok(found)
}

/// An exclusive lock on a recorder's data directory, held for the life of the process.
///
/// `.recorder.lock` lives beside the data, not in it, so the archive and quality tools never see
/// it as an input. `flock` releases the lock when the process exits for any reason, including a
/// crash, so a killed recorder never leaves the directory unusable.
struct DataDirectoryLock {
    _file: fs::File,
}

impl DataDirectoryLock {
    fn acquire(root: &Path) -> anyhow::Result<Self> {
        fs::create_dir_all(root)?;
        let path = root.join(".recorder.lock");
        let file = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)?;
        let fd = std::os::unix::io::AsRawFd::as_raw_fd(&file);
        // SAFETY: `fd` is owned by `file` and stays open for as long as the lock is held.
        let locked = unsafe { libc::flock(fd, libc::LOCK_EX | libc::LOCK_NB) } == 0;
        if !locked {
            let error = std::io::Error::last_os_error();
            anyhow::bail!(
                "another recorder holds {}. If no recorder is running, the lock is stale and \
                 clearing it is unnecessary: it is released automatically when the holder exits \
                 ({error})",
                path.display()
            );
        }
        Ok(Self { _file: file })
    }
}

fn io_error(error: impl std::fmt::Display) -> (u8, String) {
    (4, error.to_string())
}

/// The signal a service manager uses to stop this process.
///
/// `systemctl stop`/`restart` send SIGTERM; without an arm waiting for it the process is killed
/// where the kernel catches it, so nothing is flushed and the hour's files are left unreadable.
#[cfg(unix)]
fn termination_signal() -> anyhow::Result<tokio::signal::unix::Signal> {
    use tokio::signal::unix::{SignalKind, signal};
    signal(SignalKind::terminate()).map_err(anyhow::Error::from)
}

/// Termination outside Unix has no SIGTERM; a service manager there has no stop to honour.
#[cfg(not(unix))]
fn termination_signal() -> anyhow::Result<TerminationSignal> {
    Ok(TerminationSignal(std::future::pending::<()>()))
}

#[cfg(not(unix))]
struct TerminationSignal(std::future::pending<()>);

#[cfg(not(unix))]
impl TerminationSignal {
    async fn recv(&mut self) {}
}

fn json_error(error: impl std::fmt::Display) -> (u8, String) {
    (4, error.to_string())
}
