// @Input 依赖: [domain trait/model, tokio 定时器, reqwest, tokio-tungstenite]
// @Output 提供: [mock/real 行情流、REST snapshot、去重协调器、归一化器]
// @Pos 【身份】 市场接入适配层实现文件，承载 mock 与 Polymarket endpoint adapter。
//      【权力】 连接实时 WS、拉取 REST 订单簿快照，并输出统一 RawMarketMessage。
//      【约束】 当前仅使用公开行情接口，不处理私有账户通道或真实下单权限。

use async_trait::async_trait;
use domain::{
    now_ms, DataSource, EventNormalizer, IngestionError, MarketEvent, MarketStream,
    NormalizeContext, NormalizeError, OrderBookLevel, OrderedRawMessage, RawMarketMessage,
    RawSnapshot, SnapshotClient,
};
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::{HashSet, VecDeque};
use std::str::FromStr;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::sleep;
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};
use tracing::{debug, info, warn};

type WsConnection = WebSocketStream<MaybeTlsStream<TcpStream>>;

const DEFAULT_TOP_OF_BOOK_FETCH_MAX_ATTEMPTS: usize = 3;
const DEFAULT_TOP_OF_BOOK_FETCH_RETRY_BASE_DELAY_MS: u64 = 150;
const DEFAULT_DEDUP_CACHE_CAPACITY: usize = 100_000;

#[derive(Debug, Clone)]
pub struct TopOfBook {
    pub best_bid: Decimal,
    pub best_ask: Decimal,
    pub best_bid_size: Decimal,
    pub best_ask_size: Decimal,
}

#[derive(Debug, Clone, Copy)]
pub struct TopOfBookFetchPolicy {
    pub timeout_ms: u64,
    pub max_attempts: usize,
    pub retry_base_delay_ms: u64,
}

impl TopOfBookFetchPolicy {
    pub fn with_defaults(timeout_ms: u64) -> Self {
        Self {
            timeout_ms,
            max_attempts: DEFAULT_TOP_OF_BOOK_FETCH_MAX_ATTEMPTS,
            retry_base_delay_ms: DEFAULT_TOP_OF_BOOK_FETCH_RETRY_BASE_DELAY_MS,
        }
    }
}

fn parse_decimal(value: &Value) -> Option<Decimal> {
    match value {
        Value::String(s) => Decimal::from_str(s).ok(),
        Value::Number(n) => Decimal::from_str(&n.to_string()).ok(),
        _ => None,
    }
}

fn parse_levels(value: Option<&Value>) -> Vec<OrderBookLevel> {
    let mut out = Vec::new();
    let Some(Value::Array(levels)) = value else {
        return out;
    };

    for level in levels {
        let Some(obj) = level.as_object() else {
            continue;
        };
        let Some(price) = obj.get("price").and_then(parse_decimal) else {
            continue;
        };
        let Some(size) = obj.get("size").and_then(parse_decimal) else {
            continue;
        };

        out.push(OrderBookLevel { price, size });
    }

    out
}

fn select_best_bid(levels: &[OrderBookLevel]) -> Option<(Decimal, Decimal)> {
    let mut best_price: Option<Decimal> = None;
    let mut best_size = Decimal::ZERO;
    for level in levels {
        if level.price <= Decimal::ZERO || level.size <= Decimal::ZERO {
            continue;
        }
        match best_price {
            Some(current) if level.price < current => {}
            Some(current) if level.price == current => {
                best_size = best_size.max(level.size);
            }
            _ => {
                best_price = Some(level.price);
                best_size = level.size;
            }
        }
    }
    best_price.map(|price| (price, best_size))
}

fn select_best_ask(levels: &[OrderBookLevel]) -> Option<(Decimal, Decimal)> {
    let mut best_price: Option<Decimal> = None;
    let mut best_size = Decimal::ZERO;
    for level in levels {
        if level.price <= Decimal::ZERO || level.size <= Decimal::ZERO {
            continue;
        }
        match best_price {
            Some(current) if level.price > current => {}
            Some(current) if level.price == current => {
                best_size = best_size.max(level.size);
            }
            _ => {
                best_price = Some(level.price);
                best_size = level.size;
            }
        }
    }
    best_price.map(|price| (price, best_size))
}

fn parse_top_of_book_payload(payload: &Value) -> Option<TopOfBook> {
    let bids = parse_levels(payload.get("bids"));
    let asks = parse_levels(payload.get("asks"));
    let (best_bid, best_bid_size) = select_best_bid(&bids)?;
    let (best_ask, best_ask_size) = select_best_ask(&asks)?;
    if best_ask < best_bid {
        return None;
    }

    Some(TopOfBook {
        best_bid,
        best_ask,
        best_bid_size,
        best_ask_size,
    })
}

pub async fn fetch_polymarket_top_of_book(
    client: &Client,
    rest_url: &str,
    token_id: &str,
    timeout_ms: u64,
) -> Result<Option<TopOfBook>, IngestionError> {
    fetch_polymarket_top_of_book_with_policy(
        client,
        rest_url,
        token_id,
        TopOfBookFetchPolicy::with_defaults(timeout_ms),
    )
    .await
}

pub async fn fetch_polymarket_top_of_book_with_policy(
    client: &Client,
    rest_url: &str,
    token_id: &str,
    policy: TopOfBookFetchPolicy,
) -> Result<Option<TopOfBook>, IngestionError> {
    let request_url = format!("{}/book", rest_url.trim_end_matches('/'));
    let attempts = policy.max_attempts.max(1);
    let mut last_error =
        IngestionError::Connection(format!("unknown /book fetch error token_id={token_id}"));

    for attempt in 1..=attempts {
        let response = match client
            .get(&request_url)
            .query(&[("token_id", token_id)])
            .timeout(Duration::from_millis(policy.timeout_ms))
            .send()
            .await
        {
            Ok(value) => value,
            Err(err) => {
                last_error = IngestionError::Connection(format!(
                    "book request failed for token_id={token_id}: {err}"
                ));
                if attempt < attempts {
                    let delay_ms = policy.retry_base_delay_ms.saturating_mul(attempt as u64);
                    sleep(Duration::from_millis(delay_ms)).await;
                    continue;
                }
                break;
            }
        };

        let status = response.status();
        if status == reqwest::StatusCode::NOT_FOUND || status == reqwest::StatusCode::BAD_REQUEST {
            return Ok(None);
        }
        if !status.is_success() {
            last_error = IngestionError::Connection(format!(
                "book request failed for token_id={token_id} with status {status}"
            ));
            let retryable =
                status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS;
            if retryable && attempt < attempts {
                let delay_ms = policy.retry_base_delay_ms.saturating_mul(attempt as u64);
                sleep(Duration::from_millis(delay_ms)).await;
                continue;
            }
            break;
        }

        let body: Value = match response.json().await {
            Ok(payload) => payload,
            Err(err) => {
                last_error = IngestionError::Read(format!(
                    "invalid /book payload for token_id={token_id}: {err}"
                ));
                if attempt < attempts {
                    let delay_ms = policy.retry_base_delay_ms.saturating_mul(attempt as u64);
                    sleep(Duration::from_millis(delay_ms)).await;
                    continue;
                }
                break;
            }
        };

        return Ok(parse_top_of_book_payload(&body));
    }

    Err(last_error)
}

fn parse_timestamp_ms(value: Option<&Value>) -> i64 {
    let Some(ts_value) = value else {
        return 0;
    };

    let raw = match ts_value {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        _ => return 0,
    };

    if let Ok(ts) = raw.parse::<i64>() {
        if ts <= 0 {
            return 0;
        }
        if ts > 1_000_000_000_000_000 {
            return ts / 1_000_000;
        }
        if ts > 1_000_000_000_000 {
            return ts;
        }
        if ts > 1_000_000_000 {
            return ts * 1000;
        }
    }

    0
}

fn sort_bids_desc(mut levels: Vec<OrderBookLevel>) -> Vec<OrderBookLevel> {
    levels.sort_by(|a, b| b.price.cmp(&a.price));
    levels
}

fn sort_asks_asc(mut levels: Vec<OrderBookLevel>) -> Vec<OrderBookLevel> {
    levels.sort_by(|a, b| a.price.cmp(&b.price));
    levels
}

fn best_bid(levels: &[OrderBookLevel]) -> Option<OrderBookLevel> {
    levels.iter().max_by(|a, b| a.price.cmp(&b.price)).cloned()
}

fn best_ask(levels: &[OrderBookLevel]) -> Option<OrderBookLevel> {
    levels.iter().min_by(|a, b| a.price.cmp(&b.price)).cloned()
}

fn snapshot_to_market_event(
    run_id: &str,
    snapshot: RawSnapshot,
    event_prefix: &str,
    sequence: u64,
    recovery_applied: bool,
) -> RawMarketMessage {
    RawMarketMessage {
        event_id: format!("{event_prefix}-{sequence}:{}", snapshot.market_id),
        run_id: run_id.to_string(),
        source: DataSource::Rest,
        market_id: snapshot.market_id,
        outcome_id: None,
        best_bid: snapshot.best_bid,
        best_ask: snapshot.best_ask,
        last_trade: None,
        bid_size: snapshot.bid_size,
        ask_size: snapshot.ask_size,
        book_bids: snapshot.book_bids,
        book_asks: snapshot.book_asks,
        source_seq: None,
        recovery_applied,
        ts_event_ms: snapshot.ts_snapshot_ms,
        ts_ingest_ms: now_ms(),
    }
}

fn parse_book_message(
    value: &Value,
    run_id: &str,
    subscribed_assets: &HashSet<String>,
) -> Option<RawMarketMessage> {
    let market_id = value
        .get("asset_id")
        .and_then(Value::as_str)
        .or_else(|| value.get("market").and_then(Value::as_str))
        .unwrap_or_default()
        .to_string();
    if market_id.is_empty() {
        return None;
    }
    if !subscribed_assets.is_empty() && !subscribed_assets.contains(&market_id) {
        return None;
    }

    let bids = sort_bids_desc(parse_levels(value.get("bids")));
    let asks = sort_asks_asc(parse_levels(value.get("asks")));
    let best_bid_level = best_bid(&bids);
    let best_ask_level = best_ask(&asks);
    let best_bid_price = best_bid_level
        .as_ref()
        .map(|x| x.price)
        .or_else(|| value.get("best_bid").and_then(parse_decimal));
    let best_ask_price = best_ask_level
        .as_ref()
        .map(|x| x.price)
        .or_else(|| value.get("best_ask").and_then(parse_decimal));
    let bid_size = best_bid_level
        .as_ref()
        .map(|x| x.size)
        .or_else(|| value.get("bid_size").and_then(parse_decimal));
    let ask_size = best_ask_level
        .as_ref()
        .map(|x| x.size)
        .or_else(|| value.get("ask_size").and_then(parse_decimal));

    if bids.is_empty() && asks.is_empty() && best_bid_price.is_none() && best_ask_price.is_none() {
        return None;
    }

    let hash = value.get("hash").and_then(Value::as_str).unwrap_or("na");
    let ts_event_ms = parse_timestamp_ms(value.get("timestamp"));

    Some(RawMarketMessage {
        event_id: format!("ws-book:{market_id}:{hash}:{ts_event_ms}"),
        run_id: run_id.to_string(),
        source: DataSource::Ws,
        market_id,
        outcome_id: None,
        best_bid: best_bid_price,
        best_ask: best_ask_price,
        last_trade: None,
        bid_size,
        ask_size,
        book_bids: bids,
        book_asks: asks,
        source_seq: None,
        recovery_applied: false,
        ts_event_ms,
        ts_ingest_ms: now_ms(),
    })
}

fn parse_price_change_messages(
    value: &Value,
    run_id: &str,
    subscribed_assets: &HashSet<String>,
) -> Vec<RawMarketMessage> {
    let Some(changes) = value.get("price_changes").and_then(Value::as_array) else {
        return Vec::new();
    };

    let ts_event_ms = parse_timestamp_ms(value.get("timestamp"));
    let ts_ingest_ms = now_ms();
    let batch_hash = value.get("hash").and_then(Value::as_str).unwrap_or("na");
    let mut messages = Vec::new();

    for (index, change) in changes.iter().enumerate() {
        let Some(asset_id) = change.get("asset_id").and_then(Value::as_str) else {
            continue;
        };
        if !subscribed_assets.is_empty() && !subscribed_assets.contains(asset_id) {
            continue;
        }

        let price = change.get("price").and_then(parse_decimal);
        let size = change.get("size").and_then(parse_decimal);
        let side = change
            .get("side")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let (bid_size, ask_size) = if side.eq_ignore_ascii_case("buy") {
            (size, None)
        } else if side.eq_ignore_ascii_case("sell") {
            (None, size)
        } else {
            (None, None)
        };
        let hash = change
            .get("hash")
            .and_then(Value::as_str)
            .unwrap_or(batch_hash);

        messages.push(RawMarketMessage {
            event_id: format!("ws-price-change:{asset_id}:{hash}:{ts_event_ms}:{index}"),
            run_id: run_id.to_string(),
            source: DataSource::Ws,
            market_id: asset_id.to_string(),
            outcome_id: None,
            best_bid: change.get("best_bid").and_then(parse_decimal),
            best_ask: change.get("best_ask").and_then(parse_decimal),
            last_trade: price,
            bid_size,
            ask_size,
            book_bids: Vec::new(),
            book_asks: Vec::new(),
            source_seq: None,
            recovery_applied: false,
            ts_event_ms,
            ts_ingest_ms,
        });
    }

    messages
}

fn parse_polymarket_ws_value(
    value: &Value,
    run_id: &str,
    subscribed_assets: &HashSet<String>,
) -> Vec<RawMarketMessage> {
    match value {
        Value::Array(items) => items
            .iter()
            .flat_map(|item| parse_polymarket_ws_value(item, run_id, subscribed_assets))
            .collect(),
        Value::Object(_) => {
            let mut messages = parse_price_change_messages(value, run_id, subscribed_assets);
            if let Some(book_message) = parse_book_message(value, run_id, subscribed_assets) {
                messages.push(book_message);
            }
            messages
        }
        _ => Vec::new(),
    }
}

fn parse_polymarket_ws_messages(
    text: &str,
    run_id: &str,
    subscribed_assets: &HashSet<String>,
) -> Result<Vec<RawMarketMessage>, IngestionError> {
    let value: Value = serde_json::from_str(text)
        .map_err(|e| IngestionError::Read(format!("invalid ws json payload: {e}")))?;
    Ok(parse_polymarket_ws_value(&value, run_id, subscribed_assets))
}

pub struct MockMarketStream {
    connected: bool,
    needs_reconnect: bool,
    cursor: usize,
    delay_ms: u64,
    disconnect_every: Option<usize>,
    injected_disconnect_points: HashSet<usize>,
    run_id: String,
    max_events: Option<usize>,
    base_ts_ms: i64,
    pending_duplicate: Option<RawMarketMessage>,
}

impl MockMarketStream {
    pub fn new(run_id: String, delay_ms: u64, max_events: usize) -> Self {
        Self::new_inner(run_id, delay_ms, Some(max_events))
    }

    pub fn unlimited(run_id: String, delay_ms: u64) -> Self {
        Self::new_inner(run_id, delay_ms, None)
    }

    fn new_inner(run_id: String, delay_ms: u64, max_events: Option<usize>) -> Self {
        Self {
            connected: false,
            needs_reconnect: false,
            cursor: 0,
            delay_ms,
            disconnect_every: None,
            injected_disconnect_points: HashSet::new(),
            run_id,
            max_events,
            base_ts_ms: now_ms(),
            pending_duplicate: None,
        }
    }

    fn build_message(&self, idx: usize) -> RawMarketMessage {
        let bid = Decimal::new(45 + (idx % 5) as i64, 2);
        let ask = if idx.is_multiple_of(4) {
            bid - Decimal::new(1, 2)
        } else {
            bid + Decimal::new(2, 2)
        };
        let book_bids = vec![OrderBookLevel {
            price: bid,
            size: Decimal::new(10 + (idx % 3) as i64, 0),
        }];
        let book_asks = vec![OrderBookLevel {
            price: ask,
            size: Decimal::new(8 + (idx % 4) as i64, 0),
        }];
        let ts_event_ms = self.base_ts_ms + (idx as i64 * 100);

        RawMarketMessage {
            event_id: format!("ws-{idx}"),
            run_id: self.run_id.clone(),
            source: DataSource::Ws,
            market_id: "market-1".to_string(),
            outcome_id: Some("yes".to_string()),
            best_bid: Some(bid),
            best_ask: Some(ask),
            last_trade: Some((bid + ask) / Decimal::new(2, 0)),
            bid_size: book_bids.first().map(|x| x.size),
            ask_size: book_asks.first().map(|x| x.size),
            book_bids,
            book_asks,
            source_seq: Some((idx + 1) as u64),
            recovery_applied: false,
            ts_event_ms,
            ts_ingest_ms: ts_event_ms + 5,
        }
    }

    pub fn with_disconnect_every(mut self, every: usize) -> Self {
        if every > 0 {
            self.disconnect_every = Some(every);
        }
        self
    }
}

#[async_trait]
impl MarketStream for MockMarketStream {
    async fn connect(&mut self) -> Result<(), IngestionError> {
        self.connected = true;
        self.needs_reconnect = false;
        info!("mock market stream connected");
        Ok(())
    }

    async fn next_message(&mut self) -> Result<Option<RawMarketMessage>, IngestionError> {
        if !self.connected {
            return Err(IngestionError::Connection(
                "mock stream called before connect".to_string(),
            ));
        }

        if self.needs_reconnect {
            return Err(IngestionError::Connection(
                "mock stream requires reconnect".to_string(),
            ));
        }

        if let Some(every) = self.disconnect_every {
            let disconnect_point = self.cursor;
            if disconnect_point > 0
                && disconnect_point.is_multiple_of(every)
                && self.injected_disconnect_points.insert(disconnect_point)
            {
                self.connected = false;
                self.needs_reconnect = true;
                return Err(IngestionError::Connection(format!(
                    "simulated transient disconnect at cursor {disconnect_point}"
                )));
            }
        }

        if self.delay_ms > 0 {
            sleep(Duration::from_millis(self.delay_ms)).await;
        }

        if let Some(item) = self.pending_duplicate.take() {
            debug!(event_id = %item.event_id, source_seq = ?item.source_seq, "mock message emitted");
            return Ok(Some(item));
        }

        if matches!(self.max_events, Some(limit) if self.cursor >= limit) {
            return Ok(None);
        }

        let idx = self.cursor;
        let item = self.build_message(idx);
        self.cursor += 1;

        if idx > 0 && idx.is_multiple_of(7) {
            let mut duplicate = item.clone();
            duplicate.ts_ingest_ms += 1;
            self.pending_duplicate = Some(duplicate);
        }

        debug!(event_id = %item.event_id, source_seq = ?item.source_seq, "mock message emitted");
        Ok(Some(item))
    }

    async fn shutdown(&mut self, _deadline_ms: u64) -> Result<(), IngestionError> {
        self.connected = false;
        self.needs_reconnect = false;
        info!("mock market stream shutdown");
        Ok(())
    }
}

pub struct MockSnapshotClient;

#[async_trait]
impl SnapshotClient for MockSnapshotClient {
    async fn fetch_snapshot(&self, market_id: &str) -> Result<RawSnapshot, IngestionError> {
        info!(market_id = market_id, "rest_snapshot_fetched");
        let bids = vec![OrderBookLevel {
            price: Decimal::new(50, 2),
            size: Decimal::new(10, 0),
        }];
        let asks = vec![OrderBookLevel {
            price: Decimal::new(51, 2),
            size: Decimal::new(10, 0),
        }];

        Ok(RawSnapshot {
            market_id: market_id.to_string(),
            ts_snapshot_ms: now_ms(),
            best_bid: bids.first().map(|x| x.price),
            best_ask: asks.first().map(|x| x.price),
            bid_size: bids.first().map(|x| x.size),
            ask_size: asks.first().map(|x| x.size),
            book_bids: bids,
            book_asks: asks,
        })
    }
}

pub struct PolymarketRestSnapshotClient {
    base_url: String,
    client: Client,
}

impl PolymarketRestSnapshotClient {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into().trim_end_matches('/').to_string(),
            client: Client::new(),
        }
    }
}

#[async_trait]
impl SnapshotClient for PolymarketRestSnapshotClient {
    async fn fetch_snapshot(&self, market_id: &str) -> Result<RawSnapshot, IngestionError> {
        let url = format!("{}/book", self.base_url);
        let response = self
            .client
            .get(url)
            .query(&[("token_id", market_id)])
            .send()
            .await
            .map_err(|e| IngestionError::Connection(format!("rest request failed: {e}")))?;

        if !response.status().is_success() {
            return Err(IngestionError::Connection(format!(
                "rest snapshot failed with status {}",
                response.status()
            )));
        }

        let body: Value = response
            .json()
            .await
            .map_err(|e| IngestionError::Read(format!("invalid rest snapshot body: {e}")))?;

        let bids = sort_bids_desc(parse_levels(body.get("bids")));
        let asks = sort_asks_asc(parse_levels(body.get("asks")));
        let best_bid_level = best_bid(&bids);
        let best_ask_level = best_ask(&asks);

        let snapshot_market_id = body
            .get("asset_id")
            .and_then(Value::as_str)
            .unwrap_or(market_id)
            .to_string();

        info!(market_id = market_id, "rest_snapshot_fetched");

        Ok(RawSnapshot {
            market_id: snapshot_market_id,
            ts_snapshot_ms: parse_timestamp_ms(body.get("timestamp")),
            best_bid: best_bid_level.as_ref().map(|x| x.price),
            best_ask: best_ask_level.as_ref().map(|x| x.price),
            bid_size: best_bid_level.as_ref().map(|x| x.size),
            ask_size: best_ask_level.as_ref().map(|x| x.size),
            book_bids: bids,
            book_asks: asks,
        })
    }
}

pub struct PolymarketWsMarketStream {
    run_id: String,
    ws_url: String,
    asset_ids: Vec<String>,
    subscribed_assets: HashSet<String>,
    pending_messages: VecDeque<RawMarketMessage>,
    connection: Option<WsConnection>,
    connected: bool,
}

impl PolymarketWsMarketStream {
    pub fn new(run_id: String, ws_url: impl Into<String>, asset_ids: Vec<String>) -> Self {
        let subscribed_assets = asset_ids.iter().cloned().collect();
        Self {
            run_id,
            ws_url: ws_url.into(),
            asset_ids,
            subscribed_assets,
            pending_messages: VecDeque::new(),
            connection: None,
            connected: false,
        }
    }
}

#[async_trait]
impl MarketStream for PolymarketWsMarketStream {
    async fn connect(&mut self) -> Result<(), IngestionError> {
        let (mut ws, _response) = connect_async(&self.ws_url)
            .await
            .map_err(|e| IngestionError::Connection(format!("ws connect failed: {e}")))?;

        let subscribe = serde_json::json!({
            "type": "market",
            "assets_ids": self.asset_ids,
        });

        ws.send(Message::Text(subscribe.to_string().into()))
            .await
            .map_err(|e| IngestionError::Connection(format!("ws subscribe failed: {e}")))?;

        self.connection = Some(ws);
        self.pending_messages.clear();
        self.connected = true;
        info!(ws_url = %self.ws_url, "polymarket ws connected and subscribed");
        Ok(())
    }

    async fn next_message(&mut self) -> Result<Option<RawMarketMessage>, IngestionError> {
        if !self.connected {
            return Err(IngestionError::Connection(
                "polymarket ws called before connect".to_string(),
            ));
        }

        if let Some(message) = self.pending_messages.pop_front() {
            return Ok(Some(message));
        }

        let ws = self
            .connection
            .as_mut()
            .ok_or_else(|| IngestionError::Connection("missing ws connection".to_string()))?;

        loop {
            let next = ws.next().await;
            let Some(frame) = next else {
                self.connected = false;
                return Err(IngestionError::Connection(
                    "ws connection closed by server".to_string(),
                ));
            };

            match frame {
                Ok(Message::Text(text)) => {
                    match parse_polymarket_ws_messages(&text, &self.run_id, &self.subscribed_assets)
                    {
                        Ok(messages) if !messages.is_empty() => {
                            debug!(count = messages.len(), "parsed ws payload messages");
                            self.pending_messages.extend(messages);
                            if let Some(message) = self.pending_messages.pop_front() {
                                return Ok(Some(message));
                            }
                        }
                        Ok(_) => {
                            debug!("ignored unsupported ws payload");
                        }
                        Err(e) => {
                            warn!(error = %e, "failed to parse ws payload");
                        }
                    }
                }
                Ok(Message::Ping(payload)) => {
                    ws.send(Message::Pong(payload)).await.map_err(|e| {
                        IngestionError::Connection(format!("ws pong send failed: {e}"))
                    })?;
                }
                Ok(Message::Pong(_)) => {}
                Ok(Message::Binary(_)) => {}
                Ok(Message::Close(frame)) => {
                    self.connected = false;
                    return Err(IngestionError::Connection(format!(
                        "ws closed by peer: {:?}",
                        frame
                    )));
                }
                Ok(Message::Frame(_)) => {}
                Err(e) => {
                    self.connected = false;
                    return Err(IngestionError::Connection(format!("ws read failed: {e}")));
                }
            }
        }
    }

    async fn shutdown(&mut self, _deadline_ms: u64) -> Result<(), IngestionError> {
        self.connected = false;
        if let Some(mut ws) = self.connection.take() {
            ws.close(None)
                .await
                .map_err(|e| IngestionError::Connection(format!("ws close failed: {e}")))?;
        }
        info!("polymarket ws shutdown");
        Ok(())
    }
}

pub struct MergeCoordinator {
    seen: HashSet<String>,
    seen_order: VecDeque<String>,
    max_seen_events: usize,
    last_seq: Option<u64>,
}

impl MergeCoordinator {
    pub fn new(max_seen_events: usize) -> Self {
        Self {
            seen: HashSet::new(),
            seen_order: VecDeque::new(),
            max_seen_events: max_seen_events.max(1),
            last_seq: None,
        }
    }

    pub fn accept(&mut self, msg: RawMarketMessage) -> Option<OrderedRawMessage> {
        let event_id = msg.event_id.clone();
        if !self.seen.insert(event_id.clone()) {
            debug!(event_id = %msg.event_id, "duplicate dropped by merge coordinator");
            return None;
        }
        self.seen_order.push_back(event_id);
        if self.seen_order.len() > self.max_seen_events {
            if let Some(evicted) = self.seen_order.pop_front() {
                self.seen.remove(&evicted);
                debug!(
                    event_name = "ingestion_dedup_cache_evicted",
                    evicted_event_id = %evicted,
                    dedup_cache_size = self.seen_order.len(),
                    dedup_cache_capacity = self.max_seen_events,
                    "ingestion_dedup_cache_evicted"
                );
            }
        }

        if let Some(seq) = msg.source_seq {
            if let Some(last) = self.last_seq {
                if seq <= last {
                    warn!(
                        last_seq = last,
                        current_seq = seq,
                        "out-of-order source sequence observed"
                    );
                }
            }
            self.last_seq = Some(seq);
        }

        Some(msg)
    }
}

impl Default for MergeCoordinator {
    fn default() -> Self {
        Self::new(DEFAULT_DEDUP_CACHE_CAPACITY)
    }
}

pub struct ResilientIngestion<S, C> {
    stream: S,
    snapshot: C,
    merge: MergeCoordinator,
    run_id: String,
    market_ids: Vec<String>,
    reconnect_backoff_ms: u64,
    recovery_counter: u64,
    pending_recovery: VecDeque<OrderedRawMessage>,
}

impl<S, C> ResilientIngestion<S, C>
where
    S: MarketStream + Send,
    C: SnapshotClient + Send + Sync,
{
    pub fn new(
        stream: S,
        snapshot: C,
        run_id: String,
        market_ids: Vec<String>,
        reconnect_backoff_ms: u64,
    ) -> Self {
        Self {
            stream,
            snapshot,
            merge: MergeCoordinator::default(),
            run_id,
            market_ids,
            reconnect_backoff_ms,
            recovery_counter: 0,
            pending_recovery: VecDeque::new(),
        }
    }

    pub async fn connect(&mut self) -> Result<(), IngestionError> {
        self.stream.connect().await?;
        self.enqueue_snapshots("rest-bootstrap", false).await;
        Ok(())
    }

    pub async fn next_ordered(&mut self) -> Result<Option<OrderedRawMessage>, IngestionError> {
        if let Some(recovery) = self.pending_recovery.pop_front() {
            return Ok(Some(recovery));
        }

        loop {
            match self.stream.next_message().await {
                Ok(Some(msg)) => {
                    if let Some(ordered) = self.merge.accept(msg) {
                        return Ok(Some(ordered));
                    }
                }
                Ok(None) => return Ok(None),
                Err(err) => {
                    warn!(error = %err, "market stream error; reconnecting with fallback");
                    loop {
                        sleep(Duration::from_millis(self.reconnect_backoff_ms)).await;
                        match self.stream.connect().await {
                            Ok(()) => {
                                self.enqueue_snapshots("rest-recovery", true).await;
                                break;
                            }
                            Err(connect_err) => {
                                warn!(
                                    error = %connect_err,
                                    reconnect_backoff_ms = self.reconnect_backoff_ms,
                                    "market stream reconnect failed; retrying"
                                );
                            }
                        }
                    }

                    if let Some(recovery) = self.pending_recovery.pop_front() {
                        return Ok(Some(recovery));
                    }
                }
            }
        }
    }

    pub async fn shutdown(&mut self, deadline_ms: u64) -> Result<(), IngestionError> {
        self.stream.shutdown(deadline_ms).await
    }

    async fn enqueue_snapshots(&mut self, event_prefix: &str, recovery_applied: bool) {
        for market_id in self.market_ids.clone() {
            match self.snapshot.fetch_snapshot(&market_id).await {
                Ok(snapshot) => {
                    self.recovery_counter += 1;
                    let snapshot_event = snapshot_to_market_event(
                        &self.run_id,
                        snapshot,
                        event_prefix,
                        self.recovery_counter,
                        recovery_applied,
                    );

                    info!(
                        snapshot_event_id = %snapshot_event.event_id,
                        market_id = %snapshot_event.market_id,
                        bids = snapshot_event.book_bids.len(),
                        asks = snapshot_event.book_asks.len(),
                        recovery_applied,
                        "snapshot event generated from rest endpoint"
                    );

                    if let Some(ordered) = self.merge.accept(snapshot_event) {
                        self.pending_recovery.push_back(ordered);
                    }
                }
                Err(fetch_err) => {
                    warn!(market_id = %market_id, error = %fetch_err, "rest snapshot fetch failed");
                }
            }
        }
    }
}

#[derive(Default)]
pub struct SimpleEventNormalizer;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MessageShape {
    WsBook,
    WsPriceChange,
    RestSnapshot,
    MockBookLike,
    Unknown,
}

impl MessageShape {
    fn classify(raw: &OrderedRawMessage) -> Self {
        let event_id = raw.event_id.as_str();
        if event_id.starts_with("ws-book:") {
            Self::WsBook
        } else if event_id.starts_with("ws-price-change:") {
            Self::WsPriceChange
        } else if event_id.starts_with("rest-bootstrap-") || event_id.starts_with("rest-recovery-")
        {
            Self::RestSnapshot
        } else if event_id.starts_with("mock-") {
            Self::MockBookLike
        } else {
            Self::Unknown
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::WsBook => "ws_book",
            Self::WsPriceChange => "ws_price_change",
            Self::RestSnapshot => "rest_snapshot",
            Self::MockBookLike => "mock_book_like",
            Self::Unknown => "unknown",
        }
    }
}

fn validate_price_field(field: &'static str, price: Decimal) -> Result<(), NormalizeError> {
    if price.is_sign_negative() {
        return Err(NormalizeError::schema(
            "negative_price",
            format!("{field} must be >= 0, got {price}"),
        ));
    }
    if price > Decimal::ONE {
        return Err(NormalizeError::invariant(
            "price_out_of_range",
            format!("{field} must be <= 1 for CLOB probability market, got {price}"),
        ));
    }
    Ok(())
}

fn validate_size_field(field: &'static str, size: Decimal) -> Result<(), NormalizeError> {
    if size.is_sign_negative() {
        return Err(NormalizeError::schema(
            "negative_size",
            format!("{field} must be >= 0, got {size}"),
        ));
    }
    Ok(())
}

fn validate_book_levels(
    side: &'static str,
    levels: &[OrderBookLevel],
    descending: bool,
) -> Result<(), NormalizeError> {
    for (idx, level) in levels.iter().enumerate() {
        validate_price_field("book_level.price", level.price).map_err(|err| match err {
            NormalizeError::InvalidData { kind, code, detail } => NormalizeError::InvalidData {
                kind,
                code,
                detail: format!("{side}[{idx}] {detail}"),
            },
        })?;
        validate_size_field("book_level.size", level.size).map_err(|err| match err {
            NormalizeError::InvalidData { kind, code, detail } => NormalizeError::InvalidData {
                kind,
                code,
                detail: format!("{side}[{idx}] {detail}"),
            },
        })?;
    }

    for window in levels.windows(2) {
        if descending && window[0].price < window[1].price {
            return Err(NormalizeError::invariant(
                "book_not_sorted",
                format!("{side} must be sorted by descending price"),
            ));
        }
        if !descending && window[0].price > window[1].price {
            return Err(NormalizeError::invariant(
                "book_not_sorted",
                format!("{side} must be sorted by ascending price"),
            ));
        }
    }

    Ok(())
}

fn validate_raw_market_message(raw: &OrderedRawMessage) -> Result<(), NormalizeError> {
    if raw.event_id.trim().is_empty() {
        return Err(NormalizeError::schema(
            "missing_event_id",
            "event_id must not be empty",
        ));
    }
    if raw.run_id.trim().is_empty() {
        return Err(NormalizeError::schema(
            "missing_run_id",
            "run_id must not be empty",
        ));
    }
    if raw.market_id.trim().is_empty() {
        return Err(NormalizeError::schema(
            "missing_market_id",
            "market_id must not be empty",
        ));
    }
    if raw.ts_event_ms <= 0 {
        return Err(NormalizeError::schema(
            "invalid_ts_event_ms",
            format!("ts_event_ms must be positive, got {}", raw.ts_event_ms),
        ));
    }
    if raw.ts_ingest_ms <= 0 {
        return Err(NormalizeError::schema(
            "invalid_ts_ingest_ms",
            format!("ts_ingest_ms must be positive, got {}", raw.ts_ingest_ms),
        ));
    }

    let message_shape = MessageShape::classify(raw);
    validate_required_fields(raw, message_shape)?;

    if raw.best_bid.is_none()
        && raw.best_ask.is_none()
        && raw.last_trade.is_none()
        && raw.bid_size.is_none()
        && raw.ask_size.is_none()
        && raw.book_bids.is_empty()
        && raw.book_asks.is_empty()
    {
        return Err(NormalizeError::schema(
            "empty_market_payload",
            "all price/size/book fields are empty",
        ));
    }

    if let Some(price) = raw.best_bid {
        validate_price_field("best_bid", price)?;
    }
    if let Some(price) = raw.best_ask {
        validate_price_field("best_ask", price)?;
    }
    if let Some(price) = raw.last_trade {
        validate_price_field("last_trade", price)?;
    }
    if let Some(size) = raw.bid_size {
        validate_size_field("bid_size", size)?;
    }
    if let Some(size) = raw.ask_size {
        validate_size_field("ask_size", size)?;
    }

    validate_book_levels("book_bids", &raw.book_bids, true)?;
    validate_book_levels("book_asks", &raw.book_asks, false)?;

    if let (Some(best_bid), Some(best_ask)) = (raw.best_bid, raw.best_ask) {
        if best_bid > best_ask {
            return Err(NormalizeError::invariant(
                "crossed_top_of_book",
                format!("best_bid {best_bid} must be <= best_ask {best_ask}"),
            ));
        }
    }

    if let (Some(top_bid), Some(top_ask)) = (raw.book_bids.first(), raw.book_asks.first()) {
        if top_bid.price > top_ask.price {
            return Err(NormalizeError::invariant(
                "crossed_orderbook",
                format!(
                    "top bid {} must be <= top ask {}",
                    top_bid.price, top_ask.price
                ),
            ));
        }
    }

    if let (Some(best_bid), Some(top_bid)) = (raw.best_bid, raw.book_bids.first()) {
        if best_bid != top_bid.price {
            return Err(NormalizeError::invariant(
                "best_bid_mismatch",
                format!(
                    "best_bid {} does not match top bid level {}",
                    best_bid, top_bid.price
                ),
            ));
        }
    }
    if let (Some(best_ask), Some(top_ask)) = (raw.best_ask, raw.book_asks.first()) {
        if best_ask != top_ask.price {
            return Err(NormalizeError::invariant(
                "best_ask_mismatch",
                format!(
                    "best_ask {} does not match top ask level {}",
                    best_ask, top_ask.price
                ),
            ));
        }
    }

    if let (Some(bid_size), Some(top_bid)) = (raw.bid_size, raw.book_bids.first()) {
        if bid_size != top_bid.size {
            return Err(NormalizeError::invariant(
                "bid_size_mismatch",
                format!(
                    "bid_size {} does not match top bid size {}",
                    bid_size, top_bid.size
                ),
            ));
        }
    }
    if let (Some(ask_size), Some(top_ask)) = (raw.ask_size, raw.book_asks.first()) {
        if ask_size != top_ask.size {
            return Err(NormalizeError::invariant(
                "ask_size_mismatch",
                format!(
                    "ask_size {} does not match top ask size {}",
                    ask_size, top_ask.size
                ),
            ));
        }
    }

    Ok(())
}

fn validate_required_fields(
    raw: &OrderedRawMessage,
    message_shape: MessageShape,
) -> Result<(), NormalizeError> {
    match message_shape {
        MessageShape::WsBook | MessageShape::RestSnapshot | MessageShape::MockBookLike => {
            if raw.best_bid.is_none() {
                return Err(NormalizeError::schema(
                    "missing_best_bid",
                    format!("{} requires best_bid", message_shape.as_str()),
                ));
            }
            if raw.best_ask.is_none() {
                return Err(NormalizeError::schema(
                    "missing_best_ask",
                    format!("{} requires best_ask", message_shape.as_str()),
                ));
            }
            if raw.bid_size.is_none() {
                return Err(NormalizeError::schema(
                    "missing_bid_size",
                    format!("{} requires bid_size", message_shape.as_str()),
                ));
            }
            if raw.ask_size.is_none() {
                return Err(NormalizeError::schema(
                    "missing_ask_size",
                    format!("{} requires ask_size", message_shape.as_str()),
                ));
            }
            if raw.book_bids.is_empty() {
                return Err(NormalizeError::schema(
                    "missing_book_bids",
                    format!("{} requires non-empty book_bids", message_shape.as_str()),
                ));
            }
            if raw.book_asks.is_empty() {
                return Err(NormalizeError::schema(
                    "missing_book_asks",
                    format!("{} requires non-empty book_asks", message_shape.as_str()),
                ));
            }
        }
        MessageShape::WsPriceChange => {
            if raw.last_trade.is_none() {
                return Err(NormalizeError::schema(
                    "missing_last_trade",
                    "ws_price_change requires last_trade",
                ));
            }
            if raw.best_bid.is_none() {
                return Err(NormalizeError::schema(
                    "missing_best_bid",
                    "ws_price_change requires best_bid",
                ));
            }
            if raw.best_ask.is_none() {
                return Err(NormalizeError::schema(
                    "missing_best_ask",
                    "ws_price_change requires best_ask",
                ));
            }
            if raw.bid_size.is_none() && raw.ask_size.is_none() {
                return Err(NormalizeError::schema(
                    "missing_side_size",
                    "ws_price_change requires bid_size or ask_size",
                ));
            }
        }
        MessageShape::Unknown => {
            return Err(NormalizeError::schema(
                "unknown_message_shape",
                format!(
                    "event_id={} is not covered by required-field policy",
                    raw.event_id
                ),
            ));
        }
    }

    Ok(())
}

impl EventNormalizer for SimpleEventNormalizer {
    fn normalize(
        &self,
        raw: OrderedRawMessage,
        _ctx: &NormalizeContext,
    ) -> Result<Vec<MarketEvent>, NormalizeError> {
        validate_raw_market_message(&raw)?;

        let event = MarketEvent {
            event_id: raw.event_id,
            run_id: raw.run_id,
            source: raw.source,
            market_id: raw.market_id,
            outcome_id: raw.outcome_id,
            best_bid: raw.best_bid,
            best_ask: raw.best_ask,
            last_trade: raw.last_trade,
            bid_size: raw.bid_size,
            ask_size: raw.ask_size,
            book_bids: raw.book_bids,
            book_asks: raw.book_asks,
            source_seq: raw.source_seq,
            recovery_applied: raw.recovery_applied,
            ts_event_ms: raw.ts_event_ms,
            ts_ingest_ms: raw.ts_ingest_ms,
        };

        Ok(vec![event])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn test_policy(timeout_ms: u64) -> TopOfBookFetchPolicy {
        TopOfBookFetchPolicy {
            timeout_ms,
            max_attempts: 1,
            retry_base_delay_ms: 0,
        }
    }

    async fn spawn_single_response_server(status_line: &str, body: &str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test listener");
        let addr = listener.local_addr().expect("read test listener addr");
        let response = format!(
            "HTTP/1.1 {status_line}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );

        tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut req_buf = [0_u8; 1024];
                let _ = socket.read(&mut req_buf).await;
                let _ = socket.write_all(response.as_bytes()).await;
            }
        });

        format!("http://{addr}")
    }

    #[test]
    fn parse_top_of_book_payload_extracts_best_levels() {
        let payload = serde_json::json!({
            "bids": [
                {"price": "0.40", "size": "10"},
                {"price": "0.45", "size": "2"},
                {"price": "0.45", "size": "7"}
            ],
            "asks": [
                {"price": "0.55", "size": "1"},
                {"price": "0.52", "size": "5"},
                {"price": "0.52", "size": "3"}
            ]
        });

        let top = parse_top_of_book_payload(&payload).expect("top of book should parse");
        assert_eq!(top.best_bid, Decimal::new(45, 2));
        assert_eq!(top.best_ask, Decimal::new(52, 2));
        assert_eq!(top.best_bid_size, Decimal::new(7, 0));
        assert_eq!(top.best_ask_size, Decimal::new(5, 0));
    }

    #[test]
    fn parse_top_of_book_payload_rejects_empty_or_crossed_book() {
        let empty_payload = serde_json::json!({
            "bids": [],
            "asks": []
        });
        assert!(parse_top_of_book_payload(&empty_payload).is_none());

        let crossed_payload = serde_json::json!({
            "bids": [{"price": "0.60", "size": "2"}],
            "asks": [{"price": "0.58", "size": "2"}]
        });
        assert!(parse_top_of_book_payload(&crossed_payload).is_none());
    }

    #[tokio::test]
    async fn fetch_top_of_book_returns_none_for_404() {
        let base_url = spawn_single_response_server("404 Not Found", "{}").await;
        let client = Client::new();
        let result = fetch_polymarket_top_of_book_with_policy(
            &client,
            &base_url,
            "token-1",
            test_policy(200),
        )
        .await
        .expect("404 should map to None");
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn fetch_top_of_book_returns_read_error_for_invalid_json() {
        let base_url = spawn_single_response_server("200 OK", "{bad-json").await;
        let client = Client::new();
        let err = fetch_polymarket_top_of_book_with_policy(
            &client,
            &base_url,
            "token-1",
            test_policy(200),
        )
        .await
        .expect_err("invalid json should fail");
        assert!(matches!(err, IngestionError::Read(_)));
    }

    #[tokio::test]
    async fn fetch_top_of_book_returns_connection_error_when_unreachable() {
        let client = Client::new();
        let err = fetch_polymarket_top_of_book_with_policy(
            &client,
            "http://127.0.0.1:1",
            "token-1",
            test_policy(50),
        )
        .await
        .expect_err("unreachable host should fail");
        assert!(matches!(err, IngestionError::Connection(_)));
    }

    #[test]
    fn merge_coordinator_drops_duplicates() {
        let mut merge = MergeCoordinator::default();
        let msg = RawMarketMessage {
            event_id: "dup-1".to_string(),
            run_id: "run".to_string(),
            source: DataSource::Ws,
            market_id: "m1".to_string(),
            outcome_id: None,
            best_bid: Some(Decimal::new(50, 2)),
            best_ask: Some(Decimal::new(51, 2)),
            last_trade: None,
            bid_size: None,
            ask_size: None,
            book_bids: vec![OrderBookLevel {
                price: Decimal::new(50, 2),
                size: Decimal::new(10, 0),
            }],
            book_asks: vec![OrderBookLevel {
                price: Decimal::new(51, 2),
                size: Decimal::new(10, 0),
            }],
            source_seq: Some(1),
            recovery_applied: false,
            ts_event_ms: 1,
            ts_ingest_ms: 2,
        };

        assert!(merge.accept(msg.clone()).is_some());
        assert!(merge.accept(msg).is_none());
    }

    #[test]
    fn merge_coordinator_evicts_old_dedup_keys_with_bounded_capacity() {
        let mut merge = MergeCoordinator::new(2);
        let build = |event_id: &str, seq: u64| RawMarketMessage {
            event_id: event_id.to_string(),
            run_id: "run".to_string(),
            source: DataSource::Ws,
            market_id: "m1".to_string(),
            outcome_id: None,
            best_bid: Some(Decimal::new(50, 2)),
            best_ask: Some(Decimal::new(51, 2)),
            last_trade: None,
            bid_size: None,
            ask_size: None,
            book_bids: vec![OrderBookLevel {
                price: Decimal::new(50, 2),
                size: Decimal::new(10, 0),
            }],
            book_asks: vec![OrderBookLevel {
                price: Decimal::new(51, 2),
                size: Decimal::new(10, 0),
            }],
            source_seq: Some(seq),
            recovery_applied: false,
            ts_event_ms: 1_775_000_000_000,
            ts_ingest_ms: 1_775_000_000_001,
        };

        assert!(merge.accept(build("e1", 1)).is_some());
        assert!(merge.accept(build("e2", 2)).is_some());
        assert!(merge.accept(build("e1", 3)).is_none());
        assert!(merge.accept(build("e3", 4)).is_some());
        assert!(
            merge.accept(build("e1", 5)).is_some(),
            "old key should be evicted after capacity rollover"
        );
    }

    #[tokio::test]
    async fn resilient_ingestion_recovers_with_rest_event() {
        let run_id = "run-recovery".to_string();
        let stream = MockMarketStream::new(run_id.clone(), 0, 6).with_disconnect_every(3);
        let snapshot = MockSnapshotClient;
        let mut ingestion = ResilientIngestion::new(
            stream,
            snapshot,
            run_id.clone(),
            vec!["market-1".to_string()],
            0,
        );

        ingestion.connect().await.expect("connect should succeed");

        let mut seen_recovery = false;
        let mut count = 0usize;
        while let Some(msg) = ingestion
            .next_ordered()
            .await
            .expect("next_ordered should succeed")
        {
            count += 1;
            if matches!(msg.source, DataSource::Rest) && msg.recovery_applied {
                seen_recovery = true;
                assert!(!msg.book_bids.is_empty());
                assert!(!msg.book_asks.is_empty());
            }
        }

        assert!(
            seen_recovery,
            "should emit at least one recovery rest event"
        );
        assert!(
            count >= 7,
            "should include market messages plus recovery event"
        );
        ingestion
            .shutdown(100)
            .await
            .expect("shutdown should succeed");
    }

    #[test]
    fn parse_ws_book_message_extracts_orderbook_levels() {
        let payload = r#"{
            "event_type": "book",
            "asset_id": "asset-1",
            "timestamp": "1758545857499871000",
            "hash": "0xabc",
            "bids": [{"price":"0.24","size":"123.45"}],
            "asks": [{"price":"0.26","size":"345.67"}]
        }"#;

        let mut subscribed = HashSet::new();
        subscribed.insert("asset-1".to_string());
        let parsed = parse_polymarket_ws_messages(payload, "run-1", &subscribed)
            .expect("parse should succeed");

        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].market_id, "asset-1");
        assert_eq!(parsed[0].book_bids.len(), 1);
        assert_eq!(parsed[0].book_asks.len(), 1);
        assert_eq!(parsed[0].best_bid, Some(Decimal::new(24, 2)));
        assert_eq!(parsed[0].best_ask, Some(Decimal::new(26, 2)));
    }

    #[test]
    fn parse_ws_array_book_message_extracts_orderbook_levels() {
        let payload = r#"[
            {
                "asset_id": "asset-1",
                "timestamp": "1758545857499871000",
                "hash": "0xabc",
                "bids": [{"price":"0.24","size":"123.45"}],
                "asks": [{"price":"0.26","size":"345.67"}]
            }
        ]"#;

        let mut subscribed = HashSet::new();
        subscribed.insert("asset-1".to_string());
        let parsed = parse_polymarket_ws_messages(payload, "run-1", &subscribed)
            .expect("parse should succeed");

        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].market_id, "asset-1");
        assert_eq!(parsed[0].book_bids.len(), 1);
        assert_eq!(parsed[0].book_asks.len(), 1);
    }

    #[test]
    fn normalizer_rejects_ws_book_without_upstream_timestamp() {
        let payload = r#"{
            "event_type": "book",
            "asset_id": "asset-1",
            "hash": "0xabc",
            "bids": [{"price":"0.24","size":"123.45"}],
            "asks": [{"price":"0.26","size":"345.67"}]
        }"#;

        let mut subscribed = HashSet::new();
        subscribed.insert("asset-1".to_string());
        let parsed = parse_polymarket_ws_messages(payload, "run-1", &subscribed)
            .expect("parse should succeed");
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].ts_event_ms, 0);

        let normalizer = SimpleEventNormalizer;
        let err = normalizer
            .normalize(
                parsed[0].clone(),
                &NormalizeContext {
                    run_id: "run-1".to_string(),
                },
            )
            .expect_err("missing upstream timestamp must be rejected");
        assert_eq!(err.code(), "invalid_ts_event_ms");
        assert_eq!(err.kind(), domain::DataIntegrityKind::Schema);
    }

    #[test]
    fn parse_ws_price_changes_extracts_realtime_updates() {
        let payload = r#"{
            "market": "0xabc",
            "timestamp": "1758545857499871000",
            "price_changes": [
                {
                    "asset_id": "asset-1",
                    "price": "0.41",
                    "size": "12.50",
                    "side": "BUY",
                    "hash": "0xchg1",
                    "best_bid": "0.41",
                    "best_ask": "0.42"
                },
                {
                    "asset_id": "asset-2",
                    "price": "0.59",
                    "size": "8.00",
                    "side": "SELL",
                    "hash": "0xchg2",
                    "best_bid": "0.58",
                    "best_ask": "0.59"
                }
            ]
        }"#;

        let mut subscribed = HashSet::new();
        subscribed.insert("asset-1".to_string());
        let parsed = parse_polymarket_ws_messages(payload, "run-1", &subscribed)
            .expect("parse should succeed");

        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].market_id, "asset-1");
        assert_eq!(parsed[0].best_bid, Some(Decimal::new(41, 2)));
        assert_eq!(parsed[0].best_ask, Some(Decimal::new(42, 2)));
        assert_eq!(parsed[0].last_trade, Some(Decimal::new(41, 2)));
        assert_eq!(parsed[0].bid_size, Some(Decimal::new(1250, 2)));
        assert!(parsed[0].book_bids.is_empty());
        assert!(parsed[0].book_asks.is_empty());
    }

    #[test]
    fn normalizer_rejects_crossed_top_of_book() {
        let normalizer = SimpleEventNormalizer;
        let raw = RawMarketMessage {
            event_id: "mock-1".to_string(),
            run_id: "run-1".to_string(),
            source: DataSource::Ws,
            market_id: "asset-1".to_string(),
            outcome_id: None,
            best_bid: Some(Decimal::new(61, 2)),
            best_ask: Some(Decimal::new(60, 2)),
            last_trade: Some(Decimal::new(605, 3)),
            bid_size: Some(Decimal::new(10, 0)),
            ask_size: Some(Decimal::new(12, 0)),
            book_bids: vec![OrderBookLevel {
                price: Decimal::new(61, 2),
                size: Decimal::new(10, 0),
            }],
            book_asks: vec![OrderBookLevel {
                price: Decimal::new(60, 2),
                size: Decimal::new(12, 0),
            }],
            source_seq: Some(1),
            recovery_applied: false,
            ts_event_ms: 1_775_000_000_000,
            ts_ingest_ms: 1_775_000_000_010,
        };

        let err = normalizer
            .normalize(
                raw,
                &NormalizeContext {
                    run_id: "run-1".to_string(),
                },
            )
            .expect_err("crossed top of book must be rejected");

        assert_eq!(err.kind(), domain::DataIntegrityKind::Invariant);
        assert_eq!(err.code(), "crossed_top_of_book");
    }

    #[test]
    fn normalizer_replay_is_deterministic() {
        let normalizer = SimpleEventNormalizer;
        let input = vec![
            RawMarketMessage {
                event_id: "mock-1".to_string(),
                run_id: "run-1".to_string(),
                source: DataSource::Ws,
                market_id: "asset-1".to_string(),
                outcome_id: None,
                best_bid: Some(Decimal::new(50, 2)),
                best_ask: Some(Decimal::new(52, 2)),
                last_trade: Some(Decimal::new(51, 2)),
                bid_size: Some(Decimal::new(10, 0)),
                ask_size: Some(Decimal::new(8, 0)),
                book_bids: vec![OrderBookLevel {
                    price: Decimal::new(50, 2),
                    size: Decimal::new(10, 0),
                }],
                book_asks: vec![OrderBookLevel {
                    price: Decimal::new(52, 2),
                    size: Decimal::new(8, 0),
                }],
                source_seq: Some(1),
                recovery_applied: false,
                ts_event_ms: 1_775_000_000_000,
                ts_ingest_ms: 1_775_000_000_010,
            },
            RawMarketMessage {
                event_id: "mock-2".to_string(),
                run_id: "run-1".to_string(),
                source: DataSource::Ws,
                market_id: "asset-1".to_string(),
                outcome_id: None,
                best_bid: Some(Decimal::new(49, 2)),
                best_ask: Some(Decimal::new(51, 2)),
                last_trade: Some(Decimal::new(50, 2)),
                bid_size: Some(Decimal::new(5, 0)),
                ask_size: Some(Decimal::new(6, 0)),
                book_bids: vec![OrderBookLevel {
                    price: Decimal::new(49, 2),
                    size: Decimal::new(5, 0),
                }],
                book_asks: vec![OrderBookLevel {
                    price: Decimal::new(51, 2),
                    size: Decimal::new(6, 0),
                }],
                source_seq: Some(2),
                recovery_applied: false,
                ts_event_ms: 1_775_000_000_020,
                ts_ingest_ms: 1_775_000_000_030,
            },
        ];

        let replay = |raws: &[RawMarketMessage]| -> String {
            let mut out = Vec::new();
            for raw in raws {
                let mut normalized = normalizer
                    .normalize(
                        raw.clone(),
                        &NormalizeContext {
                            run_id: "run-1".to_string(),
                        },
                    )
                    .expect("normalization must pass");
                out.append(&mut normalized);
            }
            serde_json::to_string(&out).expect("serialization must pass")
        };

        let first = replay(&input);
        let second = replay(&input);
        assert_eq!(first, second);
    }

    #[test]
    fn normalizer_rejects_ws_price_change_missing_required_field() {
        let normalizer = SimpleEventNormalizer;
        let raw = RawMarketMessage {
            event_id: "ws-price-change:asset-1:hash:1:0".to_string(),
            run_id: "run-1".to_string(),
            source: DataSource::Ws,
            market_id: "asset-1".to_string(),
            outcome_id: None,
            best_bid: Some(Decimal::new(50, 2)),
            best_ask: None,
            last_trade: Some(Decimal::new(50, 2)),
            bid_size: Some(Decimal::new(10, 0)),
            ask_size: None,
            book_bids: Vec::new(),
            book_asks: Vec::new(),
            source_seq: None,
            recovery_applied: false,
            ts_event_ms: 1_775_000_000_000,
            ts_ingest_ms: 1_775_000_000_001,
        };

        let err = normalizer
            .normalize(
                raw,
                &NormalizeContext {
                    run_id: "run-1".to_string(),
                },
            )
            .expect_err("missing best_ask should be rejected");
        assert_eq!(err.kind(), domain::DataIntegrityKind::Schema);
        assert_eq!(err.code(), "missing_best_ask");
    }

    #[test]
    fn normalizer_rejects_unknown_message_shape() {
        let normalizer = SimpleEventNormalizer;
        let raw = RawMarketMessage {
            event_id: "custom-event".to_string(),
            run_id: "run-1".to_string(),
            source: DataSource::Ws,
            market_id: "asset-1".to_string(),
            outcome_id: None,
            best_bid: Some(Decimal::new(50, 2)),
            best_ask: Some(Decimal::new(51, 2)),
            last_trade: Some(Decimal::new(505, 3)),
            bid_size: Some(Decimal::new(10, 0)),
            ask_size: Some(Decimal::new(10, 0)),
            book_bids: vec![OrderBookLevel {
                price: Decimal::new(50, 2),
                size: Decimal::new(10, 0),
            }],
            book_asks: vec![OrderBookLevel {
                price: Decimal::new(51, 2),
                size: Decimal::new(10, 0),
            }],
            source_seq: None,
            recovery_applied: false,
            ts_event_ms: 1_775_000_000_000,
            ts_ingest_ms: 1_775_000_000_001,
        };

        let err = normalizer
            .normalize(
                raw,
                &NormalizeContext {
                    run_id: "run-1".to_string(),
                },
            )
            .expect_err("unknown message shape must be rejected");
        assert_eq!(err.kind(), domain::DataIntegrityKind::Schema);
        assert_eq!(err.code(), "unknown_message_shape");
    }
}
