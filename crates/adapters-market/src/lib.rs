// @Input 依赖: [domain trait/model, tokio 定时器]
// @Output 提供: [mock 行情流、去重协调器、基础归一化器]
// @Pos 【身份】 市场接入适配层 MVP 实现。
//      【权力】 生成/消费行情输入并输出统一事件。
//      【约束】 当前仅提供 mock 实现，不接入真实交易所。

use async_trait::async_trait;
use domain::{
    now_ms, DataSource, EventNormalizer, IngestionError, MarketEvent, MarketStream,
    NormalizeContext, NormalizeError, OrderedRawMessage, RawMarketMessage, RawSnapshot,
    SnapshotClient,
};
use rust_decimal::Decimal;
use std::collections::HashSet;
use std::time::Duration;
use tokio::time::sleep;
use tracing::{debug, info, warn};

pub struct MockMarketStream {
    connected: bool,
    needs_reconnect: bool,
    cursor: usize,
    delay_ms: u64,
    disconnect_every: Option<usize>,
    injected_disconnect_points: HashSet<usize>,
    messages: Vec<RawMarketMessage>,
}

impl MockMarketStream {
    pub fn new(run_id: String, delay_ms: u64, max_events: usize) -> Self {
        let mut messages = Vec::with_capacity(max_events + (max_events / 7) + 1);
        let base_ts = now_ms();

        for idx in 0..max_events {
            let bid = Decimal::new(45 + (idx % 5) as i64, 2);
            let ask = if idx % 4 == 0 {
                bid - Decimal::new(1, 2)
            } else {
                bid + Decimal::new(2, 2)
            };
            let event = RawMarketMessage {
                event_id: format!("ws-{idx}"),
                run_id: run_id.clone(),
                source: DataSource::Ws,
                market_id: "market-1".to_string(),
                outcome_id: Some("yes".to_string()),
                best_bid: Some(bid),
                best_ask: Some(ask),
                last_trade: Some((bid + ask) / Decimal::new(2, 0)),
                bid_size: Some(Decimal::new(10 + (idx % 3) as i64, 0)),
                ask_size: Some(Decimal::new(8 + (idx % 4) as i64, 0)),
                source_seq: Some((idx + 1) as u64),
                recovery_applied: false,
                ts_event_ms: base_ts + (idx as i64 * 100),
                ts_ingest_ms: base_ts + (idx as i64 * 100) + 5,
            };
            messages.push(event.clone());

            if idx > 0 && idx % 7 == 0 {
                let mut duplicate = event;
                duplicate.ts_ingest_ms += 1;
                messages.push(duplicate);
            }
        }

        Self {
            connected: false,
            needs_reconnect: false,
            cursor: 0,
            delay_ms,
            disconnect_every: None,
            injected_disconnect_points: HashSet::new(),
            messages,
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

        if self.cursor >= self.messages.len() {
            return Ok(None);
        }

        if let Some(every) = self.disconnect_every {
            let disconnect_point = self.cursor;
            if disconnect_point > 0
                && disconnect_point < self.messages.len()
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

        let item = self
            .messages
            .get(self.cursor)
            .cloned()
            .ok_or_else(|| IngestionError::Read("cursor out of range".to_string()))?;
        self.cursor += 1;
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
        Ok(RawSnapshot {
            market_id: market_id.to_string(),
            ts_snapshot_ms: now_ms(),
        })
    }
}

#[derive(Default)]
pub struct MergeCoordinator {
    seen: HashSet<String>,
    last_seq: Option<u64>,
}

impl MergeCoordinator {
    pub fn accept(&mut self, msg: RawMarketMessage) -> Option<OrderedRawMessage> {
        if !self.seen.insert(msg.event_id.clone()) {
            debug!(event_id = %msg.event_id, "duplicate dropped by merge coordinator");
            return None;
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

pub struct ResilientIngestion<S, C> {
    stream: S,
    snapshot: C,
    merge: MergeCoordinator,
    run_id: String,
    market_id: String,
    reconnect_backoff_ms: u64,
    recovery_counter: u64,
    last_source_seq: Option<u64>,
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
        market_id: String,
        reconnect_backoff_ms: u64,
    ) -> Self {
        Self {
            stream,
            snapshot,
            merge: MergeCoordinator::default(),
            run_id,
            market_id,
            reconnect_backoff_ms,
            recovery_counter: 0,
            last_source_seq: None,
        }
    }

    pub async fn connect(&mut self) -> Result<(), IngestionError> {
        self.stream.connect().await
    }

    pub async fn next_ordered(&mut self) -> Result<Option<OrderedRawMessage>, IngestionError> {
        loop {
            match self.stream.next_message().await {
                Ok(Some(msg)) => {
                    if let Some(seq) = msg.source_seq {
                        self.last_source_seq = Some(seq);
                    }

                    if let Some(ordered) = self.merge.accept(msg) {
                        return Ok(Some(ordered));
                    }
                }
                Ok(None) => return Ok(None),
                Err(err) => {
                    warn!(error = %err, "market stream error; reconnecting with fallback");
                    sleep(Duration::from_millis(self.reconnect_backoff_ms)).await;
                    self.stream.connect().await?;

                    let snapshot = self.snapshot.fetch_snapshot(&self.market_id).await?;
                    self.recovery_counter += 1;
                    let recovery_event = RawMarketMessage {
                        event_id: format!("rest-recovery-{}", self.recovery_counter),
                        run_id: self.run_id.clone(),
                        source: DataSource::Rest,
                        market_id: snapshot.market_id,
                        outcome_id: Some("yes".to_string()),
                        best_bid: Some(Decimal::new(50, 2)),
                        best_ask: Some(Decimal::new(51, 2)),
                        last_trade: Some(Decimal::new(505, 3)),
                        bid_size: Some(Decimal::new(10, 0)),
                        ask_size: Some(Decimal::new(10, 0)),
                        source_seq: None,
                        recovery_applied: true,
                        ts_event_ms: snapshot.ts_snapshot_ms,
                        ts_ingest_ms: now_ms(),
                    };

                    info!(
                        recovery_event_id = %recovery_event.event_id,
                        source_seq = ?recovery_event.source_seq,
                        "recovery event generated from rest snapshot"
                    );

                    if let Some(ordered) = self.merge.accept(recovery_event) {
                        return Ok(Some(ordered));
                    }
                }
            }
        }
    }

    pub async fn shutdown(&mut self, deadline_ms: u64) -> Result<(), IngestionError> {
        self.stream.shutdown(deadline_ms).await
    }
}

#[derive(Default)]
pub struct SimpleEventNormalizer;

impl EventNormalizer for SimpleEventNormalizer {
    fn normalize(
        &self,
        raw: OrderedRawMessage,
        _ctx: &NormalizeContext,
    ) -> Result<Vec<MarketEvent>, NormalizeError> {
        if let Some(bid) = raw.best_bid {
            if bid.is_sign_negative() {
                return Err(NormalizeError::InvalidData(
                    "negative bid is not allowed".to_string(),
                ));
            }
        }

        if let Some(ask) = raw.best_ask {
            if ask.is_sign_negative() {
                return Err(NormalizeError::InvalidData(
                    "negative ask is not allowed".to_string(),
                ));
            }
        }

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
            source_seq: Some(1),
            recovery_applied: false,
            ts_event_ms: 1,
            ts_ingest_ms: 2,
        };

        assert!(merge.accept(msg.clone()).is_some());
        assert!(merge.accept(msg).is_none());
    }

    #[tokio::test]
    async fn resilient_ingestion_recovers_with_rest_event() {
        let run_id = "run-recovery".to_string();
        let stream = MockMarketStream::new(run_id.clone(), 0, 6).with_disconnect_every(3);
        let snapshot = MockSnapshotClient;
        let mut ingestion =
            ResilientIngestion::new(stream, snapshot, run_id.clone(), "market-1".to_string(), 0);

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
}
