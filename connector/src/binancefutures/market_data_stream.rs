use std::{
    collections::HashMap,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use chrono::Utc;
use futures_util::{SinkExt, StreamExt, stream::SplitSink};
use serde_json::Value;
use titan_domain_types::{
    Event, LOCAL_ASK_DEPTH_BBO_EVENT, LOCAL_ASK_DEPTH_EVENT, LOCAL_ASK_DEPTH_SNAPSHOT_EVENT,
    LOCAL_BID_DEPTH_BBO_EVENT, LOCAL_BID_DEPTH_EVENT, LOCAL_BID_DEPTH_SNAPSHOT_EVENT,
    LOCAL_BUY_TRADE_EVENT, LOCAL_SELL_TRADE_EVENT,
};
use titan_market_service::MarketDataKind;
use tokio::{
    net::TcpStream,
    select,
    sync::{
        broadcast::{Receiver, error::RecvError},
        mpsc::{Receiver as QueueReceiver, Sender as QueueSender, channel},
    },
    time,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};
use tracing::info;
use tracing::{debug, error, warn};

use crate::{
    binancefutures::{
        BinanceFuturesError, SharedMarketSubscriptions,
        msg::{
            rest, stream,
            stream::{EventStream, Stream},
        },
        rest::BinanceFuturesClient,
    },
    connector::{
        MarketDataCommand, MarketStreamMetadata, NativeDepthLevels, NativeMarketBatch, PublishEvent,
    },
    utils::parse_depth,
};

static NEXT_REQUEST_ID: AtomicU64 = AtomicU64::new(1);
static NEXT_DEPTH_EPOCH: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MarketStreamRoute {
    /// Legacy and test endpoints that still accept every stream on one connection.
    All,
    /// Binance's high-frequency public route (depth, trade and book ticker).
    Public,
    /// Binance's regular market route (mark price and funding rate).
    Market,
}

impl MarketStreamRoute {
    fn includes(self, kind: MarketDataKind) -> bool {
        match self {
            Self::All => true,
            Self::Public => matches!(
                kind,
                MarketDataKind::Depth
                    | MarketDataKind::Trades
                    | MarketDataKind::Bbo
                    | MarketDataKind::Ticker
            ),
            Self::Market => {
                matches!(
                    kind,
                    MarketDataKind::MarkPrice | MarketDataKind::FundingRate
                )
            }
        }
    }
}

// Bootstrap is a separate owned-message queue while REST is in flight. Bound
// its memory rather than rescanning all buffered levels on each incoming diff.
const DEPTH_STAGING_BYTES: usize = 32 * 1024 * 1024;
#[derive(Default)]
struct PendingDepth {
    updates: Vec<(stream::OwnedDepth, i64)>,
    bytes: usize,
}
impl PendingDepth {
    fn push(&mut self, update: stream::OwnedDepth, receive_ts: i64) -> bool {
        let bytes = 2 * std::mem::size_of::<(stream::OwnedDepth, i64)>()
            + update.symbol.capacity()
            + (update.bids.capacity() + update.asks.capacity())
                * std::mem::size_of::<(String, String)>()
            + update
                .bids
                .iter()
                .chain(&update.asks)
                .map(|(price, quantity)| price.capacity() + quantity.capacity())
                .sum::<usize>();
        if bytes > DEPTH_STAGING_BYTES.saturating_sub(self.bytes) {
            return false;
        }
        self.bytes += bytes;
        self.updates.push((update, receive_ts));
        true
    }
}

pub struct MarketDataStream {
    client: BinanceFuturesClient,
    ev_tx: crate::connector::PublishSender,
    command_rx: Receiver<MarketDataCommand>,
    subscriptions: SharedMarketSubscriptions,
    pending_depth_messages: HashMap<String, PendingDepth>,
    prev_u: HashMap<String, i64>,
    snapshot_candidates: HashMap<String, rest::Depth>,
    pending_overflow: bool,
    stream_epochs: HashMap<String, u64>,
    canonical_symbols: HashMap<String, String>,
    rest_tx: QueueSender<(String, Result<rest::Depth, BinanceFuturesError>)>,
    rest_rx: QueueReceiver<(String, Result<rest::Depth, BinanceFuturesError>)>,
    route: MarketStreamRoute,
    /// Whether this stream reads the spot product, which names its depth stream differently.
    spot: bool,
}

#[derive(Clone, Copy, Debug)]
enum MarkPriceStreamMode {
    MarkPriceWith1s,
    MarkPrice,
    Both,
}

impl MarkPriceStreamMode {
    fn from_env() -> Self {
        match std::env::var("BINANCE_FUTURES_MARK_PRICE_STREAM_FORM")
            .unwrap_or_else(|_| "1s".to_string())
            .as_str()
        {
            "markPrice" => Self::MarkPrice,
            "both" => Self::Both,
            "1s" | "markPrice@1s" => Self::MarkPriceWith1s,
            _ => Self::MarkPriceWith1s,
        }
    }

    fn stream_names(self, symbol: &str) -> Vec<String> {
        match self {
            Self::MarkPriceWith1s => vec![format!("{symbol}@markPrice@1s")],
            Self::MarkPrice => vec![format!("{symbol}@markPrice")],
            Self::Both => vec![
                format!("{symbol}@markPrice@1s"),
                format!("{symbol}@markPrice"),
            ],
        }
    }

    fn from_env_name() -> &'static str {
        match std::env::var("BINANCE_FUTURES_MARK_PRICE_STREAM_FORM")
            .unwrap_or_else(|_| "1s".to_string())
            .as_str()
        {
            "markPrice" => "markPrice",
            "both" => "both",
            "1s" | "markPrice@1s" => "1s",
            _ => "1s",
        }
    }
}

impl MarketDataStream {
    pub fn new(
        client: BinanceFuturesClient,
        ev_tx: crate::connector::PublishSender,
        command_rx: Receiver<MarketDataCommand>,
        subscriptions: SharedMarketSubscriptions,
        route: MarketStreamRoute,
    ) -> Self {
        crate::ensure_rustls_crypto_provider();
        // The product follows the REST base the client was built with, the same rule the depth
        // snapshot path uses, so the two cannot disagree about which market is being read.
        let spot = is_spot_base(client.base_url());
        let (rest_tx, rest_rx) = channel::<(String, Result<rest::Depth, BinanceFuturesError>)>(64);
        Self {
            spot,
            client,
            ev_tx,
            command_rx,
            subscriptions,
            pending_depth_messages: Default::default(),
            prev_u: Default::default(),
            snapshot_candidates: Default::default(),
            pending_overflow: false,
            stream_epochs: Default::default(),
            canonical_symbols: Default::default(),
            rest_tx,
            rest_rx,
            route,
        }
    }

    fn buffer_depth(&mut self, symbol: String, update: stream::OwnedDepth, receive_ts: i64) {
        let pending = self.pending_depth_messages.entry(symbol).or_default();
        if !pending.push(update, receive_ts) {
            self.pending_overflow = true;
        }
    }

    pub fn invalidate_depth(&self) {
        if !self.route.includes(MarketDataKind::Depth) {
            return;
        }
        let subscriptions = self.subscriptions.lock().unwrap_or_else(|p| p.into_inner());
        for symbol in self.canonical_symbols.values().filter(|symbol| {
            subscriptions
                .get(*symbol)
                .is_some_and(|kinds| kinds.contains(&MarketDataKind::Depth))
        }) {
            self.ev_tx.send(PublishEvent::StreamInvalidated {
                symbol: symbol.clone(),
                epoch: self.stream_epochs.get(symbol).copied().unwrap_or(0),
            });
        }
    }

    fn fetch_snapshot(&self, symbol: String) {
        let client = self.client.clone();
        let rest_tx = self.rest_tx.clone();
        tokio::spawn(async move {
            let result = client.get_depth(&symbol).await;
            if let Err(error) = &result {
                tracing::warn!(%symbol, ?error, "depth snapshot request failed");
            }
            let _ = rest_tx.send((symbol, result)).await;
        });
    }

    fn streams(&self, symbol: &str, kinds: &[MarketDataKind]) -> Vec<String> {
        // Binance stream names are lower case. A mixed-case name is accepted by SUBSCRIBE and
        // then delivers nothing, which reads as a silent feed rather than a rejected request, so
        // the name is normalised here rather than trusting the caller's symbol.
        let symbol = symbol.to_ascii_lowercase();
        let symbol = symbol.as_str();
        let mut streams = Vec::new();
        let mark_price_mode = MarkPriceStreamMode::from_env();
        for kind in kinds {
            if !self.route.includes(*kind) {
                continue;
            }
            match kind {
                MarketDataKind::Depth => depth_stream_name(symbol, self.spot),
                MarketDataKind::Trades => format!("{symbol}@trade"),
                MarketDataKind::Bbo | MarketDataKind::Ticker => format!("{symbol}@bookTicker"),
                MarketDataKind::MarkPrice | MarketDataKind::FundingRate => {
                    let signatures = mark_price_mode.stream_names(symbol);
                    for stream in signatures {
                        if !streams.contains(&stream) {
                            streams.push(stream);
                        }
                    }
                    continue;
                }
            };
            let stream = if let MarketDataKind::Depth = kind {
                depth_stream_name(symbol, self.spot)
            } else if let MarketDataKind::Trades = kind {
                format!("{symbol}@trade")
            } else {
                format!("{symbol}@bookTicker")
            };
            if !streams.contains(&stream) {
                streams.push(stream);
            }
        }
        streams
    }

    async fn send_request(
        write: &mut SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>,
        method: &str,
        params: Vec<String>,
    ) -> Result<String, BinanceFuturesError> {
        let request_id = NEXT_REQUEST_ID.fetch_add(1, Ordering::Relaxed);
        debug!(%method, ?params, "sending Binance market stream request");
        let request = serde_json::json!({
            "method": method,
            "params": params,
            "id": request_id,
        });
        write
            .send(Message::Text(request.to_string().into()))
            .await?;
        Ok(request_id.to_string())
    }

    async fn send_subscription(
        &self,
        write: &mut SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>,
        method: &str,
        symbol: &str,
        kinds: &[MarketDataKind],
    ) -> Result<String, BinanceFuturesError> {
        let params = self.streams(symbol, kinds);
        if params.is_empty() {
            return Ok(String::new());
        }
        Self::send_request(write, method, params).await
    }

    fn maybe_process_mark_price_payload(
        &mut self,
        text: &str,
        value: &Value,
        ws_recv_ts: i64,
    ) -> bool {
        if let Some(event) = value.get("e").and_then(Value::as_str) {
            if event.eq_ignore_ascii_case("markprice")
                || event.eq_ignore_ascii_case("markpriceupdate")
            {
                debug!(
                    event,
                    text = %text,
                "received markPrice-like stream payload that did not match strict parser"
                    );
                match serde_json::from_value::<stream::MarkPriceUpdate>(value.clone()) {
                    Ok(stream) => {
                        self.process_message(EventStream::MarkPriceUpdate(stream), ws_recv_ts);
                        return true;
                    }
                    Err(error) => {
                        warn!(?error, %text, "markPrice payload still failed to parse");
                    }
                }
            }
            return false;
        }

        if let Some(stream_name) = value.get("stream").and_then(Value::as_str)
            && stream_name.contains("markPrice")
            && let Some(data) = value.get("data")
        {
            debug!(
                stream = %stream_name,
                "received wrapped markPrice stream payload for fallback parsing"
            );
            match serde_json::from_value::<stream::MarkPriceUpdate>(data.clone()) {
                Ok(stream) => {
                    self.process_message(EventStream::MarkPriceUpdate(stream), ws_recv_ts);
                    return true;
                }
                Err(error) => {
                    warn!(
                        ?error,
                        stream = %stream_name,
                        data = ?data,
                        "wrapped markPrice payload failed to parse"
                    );
                }
            }
        }
        false
    }

    fn publish_depth_update(&self, data: stream::OwnedDepth, receive_ts: i64) {
        let stream = MarketStreamMetadata {
            epoch: self.stream_epochs.get(&data.symbol).copied().unwrap_or(0),
            first_update_sequence: u64::try_from(data.first_update_id).unwrap_or(0),
            last_update_sequence: u64::try_from(data.last_update_id).unwrap_or(0),
            snapshot: false,
        };
        if self.ev_tx.try_send_native_market(NativeMarketBatch::Depth {
            symbol: &data.symbol,
            bids: NativeDepthLevels::Owned(&data.bids),
            asks: NativeDepthLevels::Owned(&data.asks),
            exchange_ts: data.timestamp() * 1_000_000,
            receive_ts,
            stream,
        }) {
            return;
        }
        match parse_depth(data.bids, data.asks) {
            Ok((bids, asks)) => {
                let mut events = Vec::with_capacity(bids.len() + asks.len());
                for (px, qty) in bids {
                    events.push(Event {
                        ev: LOCAL_BID_DEPTH_EVENT,
                        exch_ts: data.transaction_time * 1_000_000,
                        local_ts: receive_ts,
                        order_id: data.prev_update_id as u64,
                        px,
                        qty,
                        ival: data.last_update_id,
                        fval: 0.0,
                    });
                }
                for (px, qty) in asks {
                    events.push(Event {
                        ev: LOCAL_ASK_DEPTH_EVENT,
                        exch_ts: data.transaction_time * 1_000_000,
                        local_ts: receive_ts,
                        order_id: data.prev_update_id as u64,
                        px,
                        qty,
                        ival: data.last_update_id,
                        fval: 0.0,
                    });
                }
                self.ev_tx.send(PublishEvent::FeedBatch {
                    symbol: data.symbol,
                    events,
                    stream: Some(stream),
                });
            }
            Err(error) => error!(?error, "Couldn't parse DepthUpdate stream."),
        }
    }

    fn publish_borrowed_depth_update(
        &self,
        symbol: &str,
        data: stream::Depth<'_>,
        receive_ts: i64,
    ) {
        let stream = MarketStreamMetadata {
            epoch: self.stream_epochs.get(symbol).copied().unwrap_or(0),
            first_update_sequence: u64::try_from(data.first_update_id).unwrap_or(0),
            last_update_sequence: u64::try_from(data.last_update_id).unwrap_or(0),
            snapshot: false,
        };
        if self.ev_tx.try_send_native_market(NativeMarketBatch::Depth {
            symbol,
            bids: NativeDepthLevels::Borrowed(data.bids.as_slice()),
            asks: NativeDepthLevels::Borrowed(data.asks.as_slice()),
            exchange_ts: data.timestamp() * 1_000_000,
            receive_ts,
            stream,
        }) {
            return;
        }
        self.publish_depth_update(data.into_owned(symbol.to_owned()), receive_ts);
    }

    /// Processes one decoded WebSocket push.
    ///
    /// `ws_recv_ts` is captured immediately after tungstenite yields the text frame, before JSON
    /// decoding.  Keeping that timestamp on every feed event lets a strategy measure the complete
    /// in-process path from WS ingress, through the connector and IPC, to `on_tick`.
    fn process_message(&mut self, stream: EventStream<'_>, ws_recv_ts: i64) {
        match stream {
            EventStream::DepthUpdate(data) => {
                let Some(symbol) = self.canonical_symbols.get(data.symbol).map(String::as_str)
                else {
                    warn!(
                        symbol = data.symbol,
                        known = ?self.canonical_symbols.keys().collect::<Vec<_>>(),
                        "depth update received for an unknown symbol"
                    );
                    return;
                };
                match self.prev_u.get_mut(symbol) {
                    Some(previous)
                        if continues_chain(
                            data.prev_update_id,
                            data.first_update_id,
                            data.last_update_id,
                            *previous,
                        ) =>
                    {
                        *previous = data.last_update_id;
                        self.publish_borrowed_depth_update(symbol, data, ws_recv_ts);
                    }
                    Some(previous) => {
                        let previous = *previous;
                        let symbol = symbol.to_owned();
                        warn!(%symbol, previous, received = data.prev_update_id, "depth sequence gap; requesting a fresh snapshot");
                        self.ev_tx.send(PublishEvent::StreamInvalidated {
                            symbol: symbol.clone(),
                            epoch: self.stream_epochs.get(&symbol).copied().unwrap_or(0),
                        });
                        self.prev_u.remove(&symbol);
                        self.buffer_depth(
                            symbol.clone(),
                            data.into_owned(symbol.clone()),
                            ws_recv_ts,
                        );
                        self.fetch_snapshot(symbol);
                    }
                    None => {
                        let symbol = symbol.to_owned();
                        let first = !self.pending_depth_messages.contains_key(&symbol);
                        tracing::debug!(
                            %symbol,
                            first,
                            buffered = self.pending_depth_messages.get(&symbol).map_or(0, |p| p.updates.len()),
                            snapshots_waiting = self.snapshot_candidates.contains_key(&symbol),
                            "depth waiting for a snapshot"
                        );
                        self.buffer_depth(
                            symbol.clone(),
                            data.into_owned(symbol.clone()),
                            ws_recv_ts,
                        );
                        if let Some(snapshot) = self.snapshot_candidates.remove(&symbol) {
                            self.process_snapshot(symbol, snapshot);
                        } else if first {
                            self.fetch_snapshot(symbol);
                        }
                    }
                }
            }
            EventStream::MarkPriceUpdate(data) | EventStream::MarkPrice(data) => {
                let symbol = data.symbol.clone();
                self.ev_tx.send(PublishEvent::MarkPrice {
                    symbol: symbol.clone(),
                    mark_price: data.mark_price,
                    exch_ts: data.event_time * 1_000_000,
                });
                self.ev_tx.send(PublishEvent::Funding {
                    symbol: symbol.clone(),
                    funding_rate: data.funding_rate,
                    next_funding_time: data.next_funding_time * 1_000_000,
                    exch_ts: data.event_time * 1_000_000,
                });
            }
            EventStream::Trade(data) => {
                // A trade notice (`X: "NA"`) carries no execution: the price and quantity are both
                // zero and the id names no fill at the venue. Publishing one put placeholder rows
                // in the trade files at timestamps where nothing traded. A non-positive price or
                // quantity is the same thing stated differently, and is dropped here rather than
                // recorded: a trade record with price 0 is never a fact about the venue.
                let execution_is_usable = data.price.is_finite()
                    && data.price > 0.0
                    && data.qty.is_finite()
                    && data.qty > 0.0;
                if data.execution_type.as_deref() == Some("NA") || !execution_is_usable {
                    debug!(
                        symbol = %data.symbol,
                        id = data.id,
                        price = data.price,
                        qty = data.qty,
                        execution_type = ?data.execution_type,
                        "trade notice without an execution, not published"
                    );
                    return;
                }
                let symbol = data.symbol.clone();
                if self.ev_tx.try_send_native_market(NativeMarketBatch::Trade {
                    symbol: &data.symbol,
                    price: data.price,
                    quantity: data.qty,
                    sell: data.is_the_buyer_the_market_maker,
                    exchange_ts: data.transaction_time * 1_000_000,
                    receive_ts: ws_recv_ts,
                }) {
                    return;
                }
                self.ev_tx.send(PublishEvent::FeedBatch {
                    symbol: symbol.clone(),
                    events: vec![Event {
                        ev: {
                            if data.is_the_buyer_the_market_maker {
                                LOCAL_SELL_TRADE_EVENT
                            } else {
                                LOCAL_BUY_TRADE_EVENT
                            }
                        },
                        exch_ts: data.transaction_time * 1_000_000,
                        local_ts: ws_recv_ts,
                        order_id: 0,
                        px: data.price,
                        qty: data.qty,
                        ival: 0,
                        fval: 0.0,
                    }],
                    stream: None,
                });
            }
            EventStream::BookTicker(data) => {
                let symbol = data.symbol.clone();
                if self.ev_tx.try_send_native_market(NativeMarketBatch::Bbo {
                    symbol: &data.symbol,
                    bid_price: data.bid_price,
                    bid_quantity: data.bid_qty,
                    ask_price: data.ask_price,
                    ask_quantity: data.ask_qty,
                    exchange_ts: data.transaction_time * 1_000_000,
                    receive_ts: ws_recv_ts,
                }) {
                    return;
                }
                let local_ts = ws_recv_ts;
                let mut events = Vec::with_capacity(2);
                if data.bid_price > 0.0 {
                    events.push(Event {
                        ev: LOCAL_BID_DEPTH_BBO_EVENT,
                        exch_ts: data.transaction_time * 1_000_000,
                        local_ts,
                        order_id: 0,
                        px: data.bid_price,
                        qty: data.bid_qty,
                        ival: 0,
                        fval: 0.0,
                    });
                }
                if data.ask_price > 0.0 {
                    events.push(Event {
                        ev: LOCAL_ASK_DEPTH_BBO_EVENT,
                        exch_ts: data.transaction_time * 1_000_000,
                        local_ts,
                        order_id: 0,
                        px: data.ask_price,
                        qty: data.ask_qty,
                        ival: 0,
                        fval: 0.0,
                    });
                }
                if !events.is_empty() {
                    self.ev_tx.send(PublishEvent::FeedBatch {
                        symbol: symbol.clone(),
                        events,
                        stream: None,
                    });
                }
            }
            _ => unreachable!(),
        }
    }

    fn process_snapshot(&mut self, symbol: String, data: rest::Depth) {
        let snapshot_sequence = data.last_update_id;
        tracing::debug!(
            %symbol,
            snapshot_sequence,
            buffered = self.pending_depth_messages.get(&symbol).map_or(0, |p| p.updates.len()),
            "aligning a snapshot against buffered depth"
        );
        let mut previous = snapshot_sequence;
        let mut bridged = false;
        if let Some(pending) = self.pending_depth_messages.get(&symbol) {
            for (update, _) in &pending.updates {
                if update.last_update_id < snapshot_sequence {
                    continue;
                }
                // The same rule the live chain uses: futures names its predecessor, spot states a
                // range that must cover the next position. Checking `prev_update_id` here for a
                // spot push compared against a value the venue never sent.
                let valid = if bridged {
                    continues_chain(
                        update.predecessor(),
                        update.first_update_id,
                        update.last_update_id,
                        previous,
                    )
                } else {
                    update.first_update_id <= snapshot_sequence
                        && update.last_update_id >= snapshot_sequence
                };
                if !valid {
                    self.ev_tx.send(PublishEvent::StreamInvalidated {
                        symbol: symbol.clone(),
                        epoch: self.stream_epochs.get(&symbol).copied().unwrap_or(0),
                    });
                    self.fetch_snapshot(symbol);
                    return;
                }
                bridged = true;
                previous = update.last_update_id;
            }
        }
        if !bridged {
            tracing::debug!(%symbol, snapshot_sequence, "snapshot parked: no buffered delta carries it forward");
            self.snapshot_candidates.insert(symbol, data);
            return;
        }
        tracing::debug!(%symbol, snapshot_sequence, "snapshot bridged; publishing the book");
        let epoch = NEXT_DEPTH_EPOCH
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .expect("depth epoch exhausted");
        self.stream_epochs.insert(symbol.clone(), epoch);
        let snapshot_receive_ts = Utc::now().timestamp_nanos_opt().unwrap();
        // Spot's snapshot states no time of its own; it is timed by when it was fetched.
        let snapshot_exch_ts =
            data.timestamp().unwrap_or(snapshot_receive_ts / 1_000_000) * 1_000_000;
        if self.ev_tx.try_send_native_market(NativeMarketBatch::Depth {
            symbol: &symbol,
            bids: NativeDepthLevels::Owned(&data.bids),
            asks: NativeDepthLevels::Owned(&data.asks),
            exchange_ts: snapshot_exch_ts,
            receive_ts: snapshot_receive_ts,
            stream: MarketStreamMetadata {
                epoch,
                first_update_sequence: u64::try_from(snapshot_sequence).unwrap_or(0),
                last_update_sequence: u64::try_from(snapshot_sequence).unwrap_or(0),
                snapshot: true,
            },
        }) {
            self.finish_snapshot_sync(symbol, snapshot_sequence);
            return;
        }
        match parse_depth(data.bids, data.asks) {
            Ok((bids, asks)) => {
                let mut events = Vec::with_capacity(bids.len() + asks.len());
                for (px, qty) in bids {
                    events.push(Event {
                        ev: LOCAL_BID_DEPTH_SNAPSHOT_EVENT,
                        exch_ts: snapshot_exch_ts,
                        local_ts: Utc::now().timestamp_nanos_opt().unwrap(),
                        order_id: 0,
                        px,
                        qty,
                        ival: data.last_update_id,
                        fval: 0.0,
                    });
                }
                for (px, qty) in asks {
                    events.push(Event {
                        ev: LOCAL_ASK_DEPTH_SNAPSHOT_EVENT,
                        exch_ts: snapshot_exch_ts,
                        local_ts: Utc::now().timestamp_nanos_opt().unwrap(),
                        order_id: 0,
                        px,
                        qty,
                        ival: data.last_update_id,
                        fval: 0.0,
                    });
                }
                self.ev_tx.send(PublishEvent::FeedBatch {
                    symbol: symbol.clone(),
                    events,
                    stream: Some(MarketStreamMetadata {
                        epoch,
                        first_update_sequence: u64::try_from(snapshot_sequence).unwrap_or(0),
                        last_update_sequence: u64::try_from(snapshot_sequence).unwrap_or(0),
                        snapshot: true,
                    }),
                });
            }
            Err(error) => {
                error!(?error, "Couldn't parse Depth response.");
                return;
            }
        }
        self.finish_snapshot_sync(symbol, snapshot_sequence);
    }

    fn finish_snapshot_sync(&mut self, symbol: String, snapshot_sequence: i64) {
        let mut previous = snapshot_sequence;
        let mut synchronized = false;
        if let Some(pending) = self.pending_depth_messages.remove(&symbol) {
            for (update, receive_ts) in pending.updates {
                if update.last_update_id < snapshot_sequence {
                    continue;
                }
                let valid = if synchronized {
                    update.prev_update_id == previous
                } else {
                    update.first_update_id <= snapshot_sequence
                        && update.last_update_id >= snapshot_sequence
                };
                if !valid {
                    warn!(%symbol, previous, first = update.first_update_id, last = update.last_update_id, "pending depth sequence is not contiguous");
                    self.buffer_depth(symbol.clone(), update, receive_ts);
                    self.fetch_snapshot(symbol);
                    return;
                }
                previous = update.last_update_id;
                synchronized = true;
                self.publish_depth_update(update, receive_ts);
            }
        }
        self.prev_u.insert(symbol, previous);
    }

    pub async fn connect(&mut self, url: &str) -> Result<(), BinanceFuturesError> {
        let request = url.into_client_request()?;
        let (ws_stream, _) = connect_async(request).await?;
        let (mut write, mut read) = ws_stream.split();
        let mut ping_checker = time::interval(Duration::from_secs(10));
        let mut last_ping = Instant::now();
        let mut pending_requests: HashMap<String, String> = HashMap::new();

        let subscriptions: Vec<_> = self
            .subscriptions
            .lock()
            .unwrap()
            .iter()
            .map(|(symbol, kinds)| (symbol.clone(), kinds.iter().copied().collect::<Vec<_>>()))
            .collect();
        for (symbol, kinds) in subscriptions {
            let request_id = match self
                .send_subscription(&mut write, "SUBSCRIBE", &symbol, &kinds)
                .await
            {
                Ok(id) => id,
                Err(error) => {
                    tracing::error!(%url, %symbol, ?error, "market stream subscription failed");
                    return Err(error);
                }
            };
            if !request_id.is_empty() {
                self.canonical_symbols
                    .insert(symbol.to_ascii_uppercase(), symbol.clone());
                pending_requests.insert(
                    request_id,
                    format!("SUBSCRIBE symbol={symbol} kinds={kinds:?}"),
                );
            }
            debug!(
                %symbol,
                kinds = ?kinds,
                mode = %MarkPriceStreamMode::from_env_name(),
                "bootstrap subscription prepared"
            );
        }
        let request_id =
            Self::send_request(&mut write, "LIST_SUBSCRIPTIONS", Vec::<String>::new()).await?;
        pending_requests.insert(request_id, "LIST_SUBSCRIPTIONS".to_string());

        let mark_price_signals: Vec<String> = {
            let profile = MarkPriceStreamMode::from_env();
            let symbols = self.canonical_symbols.values().cloned().collect::<Vec<_>>();
            let mut list = Vec::new();
            for symbol in symbols {
                for mode_stream in profile.stream_names(&symbol) {
                    if mode_stream.contains("markPrice") {
                        list.push(mode_stream);
                    }
                }
            }
            list
        };
        if !mark_price_signals.is_empty() {
            debug!(
                ws_url = %url,
                mark_price_streams = ?mark_price_signals,
                "expected Binance markPrice subscriptions"
            );
        }

        loop {
            if self.pending_overflow {
                // The staging buffer filled because a snapshot is overdue, which is a book state
                // problem: drop what was staged, ask for a snapshot again, keep the socket.
                warn!(%url, "depth bootstrap staging capacity exceeded; requesting a fresh snapshot");
                self.pending_overflow = false;
                let symbols: Vec<String> = self.pending_depth_messages.keys().cloned().collect();
                for symbol in symbols {
                    self.pending_depth_messages
                        .insert(symbol.clone(), PendingDepth::default());
                    self.ev_tx.send(PublishEvent::StreamInvalidated {
                        symbol: symbol.clone(),
                        epoch: self.stream_epochs.get(&symbol).copied().unwrap_or(0),
                    });
                    self.prev_u.remove(&symbol);
                    self.snapshot_candidates.remove(&symbol);
                    self.fetch_snapshot(symbol);
                }
            }
            select! {
                Some((symbol, data)) = self.rest_rx.recv() => {
                    self.process_snapshot(symbol, data?);
                }
                _ = ping_checker.tick() => {
                    if last_ping.elapsed() > Duration::from_secs(300) {
                        warn!("Ping timeout.");
                        return Err(BinanceFuturesError::ConnectionInterrupted);
                    }
                }
                msg = self.command_rx.recv() => match msg {
                    Ok(MarketDataCommand::Subscribe { symbol, kinds }) => {
                        let request_id =
                            self.send_subscription(&mut write, "SUBSCRIBE", &symbol, &kinds).await?;
                        if !request_id.is_empty() {
                            self.canonical_symbols
                                .insert(symbol.to_ascii_uppercase(), symbol.clone());
                            pending_requests.insert(
                                request_id,
                                format!("SUBSCRIBE symbol={symbol} kinds={kinds:?}"),
                            );
                        }
                    }
                    Ok(MarketDataCommand::Unsubscribe { symbol, kinds }) => {
                        let request_id =
                            self.send_subscription(&mut write, "UNSUBSCRIBE", &symbol, &kinds).await?;
                        if !request_id.is_empty() {
                            pending_requests.insert(
                                request_id,
                                format!("UNSUBSCRIBE symbol={symbol} kinds={kinds:?}"),
                            );
                        }
                        if self.route.includes(MarketDataKind::Depth)
                            && kinds.contains(&MarketDataKind::Depth)
                        {
                            self.prev_u.remove(&symbol);
                            self.pending_depth_messages.remove(&symbol);
                            self.snapshot_candidates.remove(&symbol);
                            self.canonical_symbols.remove(&symbol.to_ascii_uppercase());
                        }
                    }
                    Ok(MarketDataCommand::Snapshot { symbol }) => {
                        if !self.route.includes(MarketDataKind::Depth) {
                            continue;
                        }
                        self.ev_tx.send(PublishEvent::StreamInvalidated {
                            epoch: self.stream_epochs.get(&symbol).copied().unwrap_or(0),
                            symbol: symbol.clone(),
                        });
                        self.prev_u.remove(&symbol);
                        self.pending_depth_messages.insert(symbol.clone(), PendingDepth::default());
                        self.snapshot_candidates.remove(&symbol);
                        self.fetch_snapshot(symbol);
                    }
                    Ok(MarketDataCommand::InitializeTrading { .. }) => {}
                    Err(RecvError::Closed) => {
                        tracing::warn!("command channel closed; ending the market data stream");
                        return Ok(());
                    }
                    Err(RecvError::Lagged(num)) => {
                        error!("{num} subscription requests were missed.");
                    }
                },
                message = read.next() => match message {
                    Some(Ok(Message::Text(text))) => {
                        let ws_recv_ts = Utc::now().timestamp_nanos_opt().unwrap();
                        let text_contains_mark = text.contains("\"markPrice\"") || text.contains("\"markprice\"");
                        if text_contains_mark {
                            info!(ws_url = %url, stream_key = self.canonical_symbols.keys().next().map(|v| v.as_str()).unwrap_or(""), raw = %text, "raw frame includes markPrice marker");
                        }
                        if text.as_bytes().starts_with(br#"{"e":"depthUpdate"#) {
                            match serde_json::from_str::<stream::Depth>(&text) {
                                Ok(depth) => self.process_message(
                                    EventStream::DepthUpdate(depth),
                                    ws_recv_ts,
                                ),
                                Err(error) => {
                                    // One unreadable frame is one lost message. Dropping the
                                    // connection over it would take every other symbol on this
                                    // socket down with it; the sequence check turns the loss into
                                    // a gap and a fresh snapshot instead.
                                    warn!(%error, %url, "unreadable depth frame; skipping it");
                                }
                            }
                            continue;
                        }
                        if let Ok(value) = serde_json::from_str::<Value>(&text)
                            && self.maybe_process_mark_price_payload(&text, &value, ws_recv_ts) {
                                continue;
                            }
                        match serde_json::from_str::<Stream>(&text) {
                            Ok(Stream::EventStream(stream)) => {
                                self.process_message(stream, ws_recv_ts);
                            }
                            Ok(Stream::Result(result)) => {
                                if let Some(label) = pending_requests.remove(&result.id) {
                                    debug!(request_id = %result.id, %label, ?result.result, ?result.error, "subscription response received");
                                } else {
                                    debug!(
                                        request_id = %result.id,
                                        ?result.result,
                                        ?result.error,
                                        "subscription response received (untracked request)"
                                    );
                                }
                                if let Some(error) = result.error {
                                    error!(
                                        request_id = %result.id,
                                        code = error.code,
                                        message = %error.msg,
                                        "subscription response error"
                                    );
                                }
                                if let Some(raw_result) = result.result.as_ref()
                                    && raw_result.is_array()
                                        && let Some(streams) = raw_result.as_array() {
                                            let mark_price_streams: Vec<_> = streams
                                                .iter()
                                                .filter_map(|item| item.as_str())
                                                .filter(|item| item.contains("markPrice"))
                                                .collect();
                                            if !mark_price_streams.is_empty() {
                                                debug!(
                                                    request_id = %result.id,
                                                    mark_price_streams = ?mark_price_streams,
                                                    "markPrice appears in LIST_SUBSCRIPTIONS response"
                                                );
                                            }
                                        }
                            }
                            Err(error) => {
                                if text_contains_mark {
                                    warn!(?error, %text, "Couldn't parse stream message for markPrice payload");
                                }
                                error!(?error, %text, "Couldn't parse Stream.");
                            }
                        }
                    }
                    Some(Ok(Message::Ping(data))) => {
                        write.send(Message::Pong(data)).await?;
                        last_ping = Instant::now();
                    }
                    Some(Ok(Message::Close(close_frame))) => {
                        return Err(BinanceFuturesError::ConnectionAbort(
                            close_frame.map(|f| f.to_string()).unwrap_or(String::new())
                        ));
                    }
                    Some(Ok(Message::Binary(_)))
                    | Some(Ok(Message::Frame(_)))
                    | Some(Ok(Message::Pong(_))) => {}
                    Some(Err(error)) => {
                        return Err(BinanceFuturesError::from(error));
                    }
                    None => {
                        return Err(BinanceFuturesError::ConnectionInterrupted);
                    }
                }
            }
        }
    }
}

/// Whether a REST base names Binance spot rather than one of its futures products.
///
/// Spot answers on `api.binance.com` with `/api/v3/...` paths; USDⓈ-M and COIN-M answer on
/// `fapi`/`dapi` hosts. The host decides the product, so it is what the rest of the stream reads.
fn is_spot_base(base_url: &str) -> bool {
    // `dapi.binance.com` contains `api.binance.com` as a substring, so the futures hosts are
    // excluded first rather than tested by containment alone.
    let futures = base_url.contains("fapi.binance.com") || base_url.contains("dapi.binance.com");
    if futures {
        return false;
    }
    base_url.contains("api.binance.com") || base_url.contains("/api/v3")
}

/// The depth stream name for a product.
///
/// Futures publish a real-time book on `@depth@0ms`; spot has no such stream and answers a
/// subscribe to it with nothing at all — the connection stays up and only trades arrive, which is
/// why a spot market recorded trades and no book. Spot's fastest depth stream is `@depth@100ms`.
fn depth_stream_name(symbol: &str, spot: bool) -> String {
    if spot {
        format!("{symbol}@depth@100ms")
    } else {
        format!("{symbol}@depth@0ms")
    }
}

/// Whether a depth push continues the chain the book has already applied.
///
/// Binance states the predecessor explicitly on futures (`pu`), so the chain is exact: the push
/// applies only when `pu` is the `u` of the last applied update. Spot states no predecessor; its
/// contract is that the new `U..u` range covers the position the book holds next, checked as
/// `U <= last + 1 && u >= last + 1`. Both rules reject a hole and accept a repeat, and a repeat is
/// dropped by the sequence check downstream.
fn continues_chain(
    previous_of_push: Option<i64>,
    first_update_id: i64,
    last_update_id: i64,
    last_applied: i64,
) -> bool {
    match previous_of_push {
        Some(previous) => previous == last_applied,
        None => {
            first_update_id <= last_applied.saturating_add(1)
                && last_update_id >= last_applied.saturating_add(1)
        }
    }
}

#[cfg(test)]
mod tests {
    /// A frame a venue sends that the adapter cannot read is one lost message. Tearing the socket
    /// down would drop every other symbol sharing it, so the message path must not produce a
    /// connection-level error: only a network failure or the venue closing the socket may.
    #[test]
    fn unreadable_frames_do_not_produce_a_connection_error() {
        // The parse failure itself is handled by logging and skipping, so what this pins is that
        // `connect` has no message-level `return Err` left. The remaining aborts are the ping
        // timeout, a close frame, a transport error and an ended stream.
        let source = include_str!("market_data_stream.rs");
        let body = source
            .split("pub async fn connect")
            .nth(1)
            .expect("connect is defined");
        let connect_body = body.split("async fn send_request").next().unwrap_or(body);
        let aborts: Vec<&str> = connect_body
            .lines()
            .filter(|line| line.contains("return Err(BinanceFuturesError::"))
            .map(str::trim)
            .collect();
        // Four network-level exits, at most: ping timeout, close frame, transport error, end.
        assert!(
            aborts.len() <= 4,
            "a message-level failure must not end the connection: {aborts:?}"
        );
        assert!(
            !connect_body.contains("invalid depth frame"),
            "an unreadable frame must be skipped, not abort the connection"
        );
        assert!(
            !connect_body.contains("ConnectionAbort(\n                    \"depth bootstrap"),
            "a full staging buffer must request a snapshot, not abort the connection"
        );
    }

    #[test]
    fn the_product_is_read_from_the_rest_host() {
        // Spot answers on api.binance.com; the futures products use fapi/dapi hosts. Judging by a
        // `/api/v3` path instead missed the spot host and left spot on the futures rule.
        assert!(super::is_spot_base("https://api.binance.com"));
        assert!(!super::is_spot_base("https://fapi.binance.com"));
        assert!(!super::is_spot_base("https://dapi.binance.com"));
    }

    #[test]
    fn the_depth_stream_name_follows_the_product() {
        // Spot has no `@depth@0ms`: a subscribe to it is accepted and then never delivers a book.
        // Live check: `btcusdt@depth@0ms` on the spot host sent no depthUpdate in 8s while
        // `btcusdt@depth@100ms` delivered one immediately.
        assert_eq!(
            super::depth_stream_name("btcusdt", true),
            "btcusdt@depth@100ms"
        );
        assert_eq!(
            super::depth_stream_name("btcusdt", false),
            "btcusdt@depth@0ms"
        );
    }

    #[test]
    fn the_sequence_chain_accepts_futures_and_spot_rules() {
        // Futures states the predecessor: only `pu == last applied u` continues.
        assert!(super::continues_chain(Some(100), 101, 105, 100));
        assert!(!super::continues_chain(Some(99), 100, 105, 100), "stale pu");
        assert!(!super::continues_chain(Some(105), 106, 110, 100), "hole");

        // Spot states no predecessor: the new range must cover the next position.
        // Live shape: snapshot lastUpdateId=103873490973, then U=103873491022 u=103873491030.
        assert!(super::continues_chain(None, 101, 105, 100));
        assert!(
            super::continues_chain(None, 95, 105, 100),
            "overlapping replay"
        );
        assert!(!super::continues_chain(None, 106, 110, 100), "hole");
        assert!(
            super::continues_chain(None, 100, 105, 100),
            "a push starting at the held id is not a hole"
        );
    }

    #[test]
    fn a_trade_notice_is_recognised_as_having_no_execution() {
        // Copied from the live socket. `X: "NA"` marks a notice rather than a fill: the price and
        // quantity are both "0" and the id names nothing at the venue. Publishing one wrote
        // `price: 0, qty: 0` rows into the trade files at timestamps where no trade happened.
        let notice = r#"{"e":"trade","E":1795848444056,"T":1795848444056,"s":"XAUUSDT","t":264942918,"p":"0","q":"0","X":"NA","m":true,"st":1}"#;
        let parsed = serde_json::from_str::<super::stream::EventStream<'_>>(notice)
            .expect("the notice parses");
        match parsed {
            super::stream::EventStream::Trade(trade) => {
                assert_eq!(trade.execution_type.as_deref(), Some("NA"));
                assert_eq!(trade.price, 0.0);
                assert_eq!(trade.qty, 0.0);
            }
            other => panic!("expected a trade, got {other:?}"),
        }

        let fill = r#"{"e":"trade","E":1,"T":1,"s":"XAUUSDT","t":1,"p":"3664.97","q":"2.545","X":"MARKET","m":true,"st":1}"#;
        match serde_json::from_str::<super::stream::EventStream<'_>>(fill).unwrap() {
            super::stream::EventStream::Trade(trade) => {
                assert_eq!(trade.execution_type.as_deref(), Some("MARKET"));
                assert!(trade.price > 0.0 && trade.qty > 0.0);
            }
            other => panic!("expected a trade, got {other:?}"),
        }
    }

    #[test]
    fn bootstrap_capacity_tracks_bytes_and_accepts_large_batches() {
        let mut pending = super::PendingDepth::default();
        let update = || super::stream::OwnedDepth {
            transaction_time: 0,
            event_time: 0,
            symbol: String::from("BTCUSDT"),
            first_update_id: 1,
            last_update_id: 1,
            prev_update_id: 0,
            bids: (0..40_000)
                .map(|_| (String::from("100"), String::from("1")))
                .collect(),
            asks: Vec::new(),
        };
        assert!(pending.push(update(), 0));
        assert_eq!(pending.updates[0].0.bids.len(), 40_000);
        let bytes = pending.bytes;
        assert!(bytes > 40_000 * std::mem::size_of::<(String, String)>());
        let mut large = update();
        large.symbol = String::with_capacity(super::DEPTH_STAGING_BYTES);
        assert!(!pending.push(large, 0));
        assert_eq!(pending.bytes, bytes);
        assert_eq!(pending.updates.len(), 1);
    }
    use super::*;
    use std::{
        collections::HashSet,
        sync::{Arc, Mutex},
    };

    #[test]
    fn split_routes_accept_only_their_assigned_market_kinds() {
        assert!(MarketStreamRoute::Public.includes(MarketDataKind::Depth));
        assert!(MarketStreamRoute::Public.includes(MarketDataKind::Trades));
        assert!(MarketStreamRoute::Public.includes(MarketDataKind::Bbo));
        assert!(!MarketStreamRoute::Public.includes(MarketDataKind::MarkPrice));
        assert!(!MarketStreamRoute::Public.includes(MarketDataKind::FundingRate));
        assert!(MarketStreamRoute::Market.includes(MarketDataKind::MarkPrice));
        assert!(MarketStreamRoute::Market.includes(MarketDataKind::FundingRate));
        assert!(!MarketStreamRoute::Market.includes(MarketDataKind::Depth));
    }

    #[tokio::test]
    async fn mark_price_frame_publishes_price_and_funding_independently() {
        let client = BinanceFuturesClient::new("http://localhost", "", "");
        let (events, mut receiver) = crate::connector::test_publish_channel();
        let (_commands, command_rx) = tokio::sync::broadcast::channel(4);
        let mut market_stream = MarketDataStream::new(
            client,
            events,
            command_rx,
            Arc::new(Mutex::new(HashMap::new())),
            MarketStreamRoute::Market,
        );
        let update = serde_json::from_str::<EventStream<'_>>(
            r#"{"e":"markPriceUpdate","E":1562305380000,"s":"BTCUSDT","p":"11794.15000000","i":"11793.84535841","P":"11780.83846368","r":"-0.00038100","T":1562306400000}"#,
        )
        .unwrap();
        market_stream.process_message(update, 0);

        assert!(matches!(
            receiver.recv().await,
            Some(PublishEvent::MarkPrice {
                symbol,
                mark_price,
                exch_ts: 1_562_305_380_000_000_000,
            }) if symbol == "btcusdt" && mark_price == 11_794.15
        ));
        assert!(matches!(
            receiver.recv().await,
            Some(PublishEvent::Funding {
                symbol,
                funding_rate,
                next_funding_time: 1_562_306_400_000_000_000,
                exch_ts: 1_562_305_380_000_000_000,
            }) if symbol == "btcusdt" && funding_rate == -0.000381
        ));
    }

    /// The mark price fallback parses a `serde_json::Value`, where the text is owned. A
    /// `deserialize_with` that asks for `&str` fails there with "expected a borrowed string", and
    /// the funding rate that frame carries is silently never recorded.
    #[tokio::test]
    async fn mark_price_frame_parses_from_an_owned_value() {
        let client = BinanceFuturesClient::new("http://localhost", "", "");
        let (events, mut receiver) = crate::connector::test_publish_channel();
        let (_commands, command_rx) = tokio::sync::broadcast::channel(4);
        let mut market_stream = MarketDataStream::new(
            client,
            events,
            command_rx,
            Arc::new(Mutex::new(HashMap::new())),
            MarketStreamRoute::Market,
        );
        let frame: serde_json::Value = serde_json::from_str(
            r#"{"e":"markPriceUpdate","E":1795507714685,"s":"XAUUSDT","p":"3625.83","ap":"3625.83","P":"3627.36","i":"3624.96","r":"0.00001303","T":1795521600000,"st":1}"#,
        )
        .unwrap();
        let published =
            market_stream.maybe_process_mark_price_payload(&frame.to_string(), &frame, 0);
        assert!(
            published,
            "a mark price frame must parse from an owned value"
        );
        assert!(matches!(
            receiver.recv().await,
            Some(PublishEvent::MarkPrice { symbol, .. }) if symbol == "xauusdt"
        ));
        assert!(matches!(
            receiver.recv().await,
            Some(PublishEvent::Funding { symbol, .. }) if symbol == "xauusdt"
        ));
    }

    #[tokio::test]
    async fn rest_snapshot_and_contiguous_delta_preserve_sequence_and_advance_epoch() {
        let client = BinanceFuturesClient::new("http://localhost", "", "");
        let (events, mut receiver) = crate::connector::test_publish_channel();
        let (_commands, command_rx) = tokio::sync::broadcast::channel(4);
        let mut stream = MarketDataStream::new(
            client,
            events,
            command_rx,
            Arc::new(Mutex::new(HashMap::new())),
            MarketStreamRoute::All,
        );
        stream
            .canonical_symbols
            .insert("BTCUSDT".to_owned(), "btcusdt".to_owned());
        let bridge = serde_json::from_str::<EventStream<'_>>(
            r#"{"e":"depthUpdate","E":1,"T":1,"s":"BTCUSDT","U":9,"u":10,"pu":8,"b":[],"a":[]}"#,
        )
        .unwrap();
        stream.process_message(bridge, 1);
        stream.process_snapshot(
            "btcusdt".to_owned(),
            rest::Depth {
                last_update_id: 10,
                event_time: Some(1),
                transaction_time: Some(1),
                bids: vec![("100".to_owned(), "1".to_owned())],
                asks: vec![("101".to_owned(), "2".to_owned())],
            },
        );
        let first = match receiver.recv().await.unwrap() {
            PublishEvent::FeedBatch {
                stream: Some(stream),
                ..
            } => stream,
            _ => panic!("expected Binance Futures snapshot"),
        };
        assert!(first.snapshot);
        assert!(first.epoch > 0);
        assert_eq!(first.last_update_sequence, 10);
        receiver.recv().await.expect("buffered bridging delta");

        let delta = serde_json::from_str::<EventStream<'_>>(
            r#"{"e":"depthUpdate","E":2,"T":2,"s":"BTCUSDT","U":11,"u":11,"pu":10,"b":[["100","3"]],"a":[]}"#,
        )
        .unwrap();
        stream.process_message(delta, 3);
        let delta = match receiver.recv().await.unwrap() {
            PublishEvent::FeedBatch {
                stream: Some(stream),
                ..
            } => stream,
            _ => panic!("expected Binance Futures delta"),
        };
        assert!(!delta.snapshot);
        assert_eq!(delta.epoch, first.epoch);
        assert_eq!(delta.first_update_sequence, 11);
        assert_eq!(delta.last_update_sequence, 11);

        let gap = serde_json::from_str::<EventStream<'_>>(
            r#"{"e":"depthUpdate","E":3,"T":3,"s":"BTCUSDT","U":12,"u":12,"pu":9,"b":[],"a":[]}"#,
        )
        .unwrap();
        stream.process_message(gap, 4);
        assert!(matches!(
            receiver.recv().await,
            Some(PublishEvent::StreamInvalidated { epoch, .. }) if epoch == first.epoch
        ));

        stream.process_snapshot(
            "btcusdt".to_owned(),
            rest::Depth {
                last_update_id: 20,
                event_time: Some(4),
                transaction_time: Some(4),
                bids: vec![],
                asks: vec![],
            },
        );
        assert!(
            stream.snapshot_candidates.contains_key("btcusdt"),
            "unbridged snapshot must remain private"
        );
        assert_eq!(stream.stream_epochs["btcusdt"], first.epoch);
        let bridge = serde_json::from_str::<EventStream<'_>>(
            r#"{"e":"depthUpdate","E":4,"T":4,"s":"BTCUSDT","U":19,"u":21,"pu":18,"b":[],"a":[]}"#,
        )
        .unwrap();
        stream.process_message(bridge, 5);
        let recovered = match receiver.recv().await.unwrap() {
            PublishEvent::FeedBatch {
                stream: Some(stream),
                ..
            } => stream,
            _ => panic!("expected Binance Futures recovery snapshot"),
        };
        assert!(recovered.snapshot);
        assert!(recovered.epoch > first.epoch);
        assert_eq!(recovered.last_update_sequence, 20);
    }

    /// 实盘冒烟：连接 Binance USD-M 测试网 WS，订阅 btcusdt 的
    /// trade/depth@0ms/markPrice/bookTicker，验证收到深度、成交、资金费与 BBO 事件。
    /// 运行：`cargo test --all-features binancefutures::market_data_stream::tests::live_ws -- --ignored --nocapture`
    #[tokio::test]
    #[ignore]
    async fn live_ws() {
        let client = BinanceFuturesClient::new("https://testnet.binancefuture.com", "", "");
        let (ev_tx, mut ev_rx) = crate::connector::test_publish_channel();
        let (symbol_tx, _) = tokio::sync::broadcast::channel(16);
        let subscriptions = std::sync::Arc::new(std::sync::Mutex::new(HashMap::from([(
            "btcusdt".to_string(),
            HashSet::from([
                MarketDataKind::Depth,
                MarketDataKind::Trades,
                MarketDataKind::Bbo,
                MarketDataKind::FundingRate,
            ]),
        )])));
        let mut stream = MarketDataStream::new(
            client,
            ev_tx,
            symbol_tx.subscribe(),
            subscriptions,
            MarketStreamRoute::All,
        );

        let handle = tokio::spawn(async move {
            let mut last_err = None;
            for attempt in 0..3 {
                match stream.connect("wss://fstream.binancefuture.com/ws").await {
                    Ok(()) => return Ok::<(), BinanceFuturesError>(()),
                    Err(e) => {
                        eprintln!("connect attempt {attempt} failed: {e:?}; retrying");
                        last_err = Some(e);
                        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    }
                }
            }
            Err(last_err.unwrap())
        });

        let mut feed_depth = 0usize;
        let mut feed_bbo = 0usize;
        let mut feed_trade = 0usize;
        let mut funding = 0usize;
        let mut snapshots = 0usize;
        let mut deltas = 0usize;
        let mut epoch = None;
        let mut last_sequence = None;

        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
        while tokio::time::Instant::now() < deadline {
            match tokio::time::timeout(std::time::Duration::from_secs(3), ev_rx.recv()).await {
                Ok(Some(PublishEvent::Funding {
                    symbol,
                    funding_rate,
                    ..
                })) => {
                    assert_eq!(symbol, "btcusdt");
                    assert!(funding_rate.is_finite());
                    funding += 1;
                }
                Ok(Some(PublishEvent::FeedBatch {
                    symbol,
                    events,
                    stream,
                })) => {
                    assert_eq!(symbol, "btcusdt");
                    for event in events {
                        if event.is(LOCAL_BID_DEPTH_EVENT)
                            || event.is(LOCAL_ASK_DEPTH_EVENT)
                            || event.is(LOCAL_BID_DEPTH_SNAPSHOT_EVENT)
                            || event.is(LOCAL_ASK_DEPTH_SNAPSHOT_EVENT)
                        {
                            feed_depth += 1;
                        } else if event.is(LOCAL_BID_DEPTH_BBO_EVENT)
                            || event.is(LOCAL_ASK_DEPTH_BBO_EVENT)
                        {
                            feed_bbo += 1;
                        } else if event.is(LOCAL_BUY_TRADE_EVENT)
                            || event.is(LOCAL_SELL_TRADE_EVENT)
                        {
                            feed_trade += 1;
                        }
                    }
                    if let Some(stream) = stream {
                        assert!(stream.epoch > 0);
                        assert!(stream.first_update_sequence <= stream.last_update_sequence);
                        if stream.snapshot {
                            snapshots += 1;
                            epoch = Some(stream.epoch);
                            last_sequence = Some(stream.last_update_sequence);
                        } else {
                            deltas += 1;
                            assert_eq!(epoch, Some(stream.epoch));
                            if let Some(previous) = last_sequence {
                                assert!(
                                    stream.last_update_sequence >= previous,
                                    "depth sequence regressed: previous={previous}, current={stream:?}"
                                );
                            }
                            last_sequence = Some(stream.last_update_sequence);
                        }
                    }
                }
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(_elapsed) => {
                    eprintln!(
                        "no event for 3s (depth={feed_depth} bbo={feed_bbo} trade={feed_trade} funding={funding})"
                    );
                    if snapshots > 0 && deltas > 0 && feed_bbo > 0 && funding > 0 {
                        break;
                    }
                }
            }
        }

        handle.abort();
        println!(
            "depth={feed_depth} snapshots={snapshots} deltas={deltas} bbo={feed_bbo} trade={feed_trade} funding={funding} epoch={epoch:?} last_sequence={last_sequence:?}"
        );
        assert!(feed_depth > 0, "no depth feed events received");
        assert!(snapshots > 0, "no depth snapshot received");
        assert!(deltas > 0, "no depth delta received after snapshot");
        assert!(
            feed_trade > 0 || feed_bbo > 0,
            "no trade/BBO feed events received"
        );
        assert!(funding > 0, "no markPrice/funding events received");
    }
}
