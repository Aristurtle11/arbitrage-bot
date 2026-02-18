// @Input 依赖: [domain 事件模型与 Strategy trait]
// @Output 提供: [MarketStateStore 状态聚合器、策略构建期元数据选项、可插拔机会检测策略实现]
// @Pos 【身份】 策略引擎层实现。
//      【权力】 聚合快照+增量行情状态，并从状态化事件生成机会事件。
//      【约束】 输出机会事件必须保持可回放与可执行字段契约，兼容单腿与多腿 paper 执行路径。

use domain::{now_ms, MarketEvent, OpportunityEvent, Strategy, StrategyContext, StrategyError};
use num_traits::ToPrimitive;
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};
use tracing::debug;

#[derive(Debug, Clone)]
pub struct MarketState {
    pub market_id: String,
    pub outcome_id: Option<String>,
    pub best_bid: Option<Decimal>,
    pub best_ask: Option<Decimal>,
    pub last_trade: Option<Decimal>,
    pub bid_size: Option<Decimal>,
    pub ask_size: Option<Decimal>,
    pub book_bids: Vec<domain::OrderBookLevel>,
    pub book_asks: Vec<domain::OrderBookLevel>,
    pub last_event_id: String,
    pub last_ts_event_ms: i64,
    pub seen_events: u64,
}

impl MarketState {
    fn from_event(event: &MarketEvent) -> Self {
        Self {
            market_id: event.market_id.clone(),
            outcome_id: event.outcome_id.clone(),
            best_bid: event.best_bid,
            best_ask: event.best_ask,
            last_trade: event.last_trade,
            bid_size: event.bid_size,
            ask_size: event.ask_size,
            book_bids: event.book_bids.clone(),
            book_asks: event.book_asks.clone(),
            last_event_id: event.event_id.clone(),
            last_ts_event_ms: event.ts_event_ms,
            seen_events: 1,
        }
    }
}

#[derive(Debug, Default)]
pub struct MarketStateStore {
    states: HashMap<String, MarketState>,
}

impl MarketStateStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn state(&self, market_id: &str) -> Option<&MarketState> {
        self.states.get(market_id)
    }

    pub fn apply_event(&mut self, event: &MarketEvent) -> MarketEvent {
        let state = self
            .states
            .entry(event.market_id.clone())
            .or_insert_with(|| MarketState::from_event(event));

        if state.seen_events > 1 || state.last_event_id != event.event_id {
            if let Some(outcome_id) = event.outcome_id.clone() {
                state.outcome_id = Some(outcome_id);
            }
            if let Some(best_bid) = event.best_bid {
                state.best_bid = Some(best_bid);
            }
            if let Some(best_ask) = event.best_ask {
                state.best_ask = Some(best_ask);
            }
            if let Some(last_trade) = event.last_trade {
                state.last_trade = Some(last_trade);
            }
            if let Some(bid_size) = event.bid_size {
                state.bid_size = Some(bid_size);
            }
            if let Some(ask_size) = event.ask_size {
                state.ask_size = Some(ask_size);
            }
            if !event.book_bids.is_empty() {
                state.book_bids = event.book_bids.clone();
            }
            if !event.book_asks.is_empty() {
                state.book_asks = event.book_asks.clone();
            }
            state.last_event_id = event.event_id.clone();
            state.last_ts_event_ms = event.ts_event_ms;
            state.seen_events += 1;
        }

        MarketEvent {
            event_id: event.event_id.clone(),
            run_id: event.run_id.clone(),
            source: event.source.clone(),
            market_id: event.market_id.clone(),
            outcome_id: event
                .outcome_id
                .clone()
                .or_else(|| state.outcome_id.clone()),
            best_bid: event.best_bid.or(state.best_bid),
            best_ask: event.best_ask.or(state.best_ask),
            last_trade: event.last_trade.or(state.last_trade),
            bid_size: event.bid_size.or(state.bid_size),
            ask_size: event.ask_size.or(state.ask_size),
            book_bids: if event.book_bids.is_empty() {
                state.book_bids.clone()
            } else {
                event.book_bids.clone()
            },
            book_asks: if event.book_asks.is_empty() {
                state.book_asks.clone()
            } else {
                event.book_asks.clone()
            },
            source_seq: event.source_seq,
            recovery_applied: event.recovery_applied,
            ts_event_ms: event.ts_event_ms,
            ts_ingest_ms: event.ts_ingest_ms,
        }
    }
}

pub type BoxedStrategy = Box<dyn Strategy + Send>;

#[derive(Debug, Clone, Default)]
pub struct StrategyBuildOptions {
    pub closeout_end_ts_ms: HashMap<String, i64>,
}

pub struct RegisteredStrategy {
    strategy_id: String,
    inner: BoxedStrategy,
}

impl RegisteredStrategy {
    pub fn new(
        strategy_id: impl Into<String>,
        inner: BoxedStrategy,
    ) -> Result<Self, StrategyError> {
        let strategy_id = strategy_id.into();
        if strategy_id.trim().is_empty() {
            return Err(StrategyError::InvalidInput(
                "strategy_id must not be empty".to_string(),
            ));
        }
        Ok(Self { strategy_id, inner })
    }
}

pub struct StrategyEngine {
    strategies: Vec<RegisteredStrategy>,
}

impl StrategyEngine {
    pub fn new(strategies: Vec<RegisteredStrategy>) -> Result<Self, StrategyError> {
        if strategies.is_empty() {
            return Err(StrategyError::InvalidInput(
                "at least one strategy plugin is required".to_string(),
            ));
        }

        Ok(Self { strategies })
    }

    pub fn from_builtin_ids(
        ids: &[String],
        min_edge_bps: i64,
        fee_bps: i64,
        market_ids: &[String],
        build_options: &StrategyBuildOptions,
    ) -> Result<Self, StrategyError> {
        if ids.is_empty() {
            return Err(StrategyError::InvalidInput(
                "strategy list must not be empty".to_string(),
            ));
        }

        let mut registered = Vec::with_capacity(ids.len());
        for id in ids {
            let strategy_id = id.trim();
            if strategy_id.is_empty() {
                return Err(StrategyError::InvalidInput(
                    "strategy id must not be empty".to_string(),
                ));
            }

            let plugin = build_builtin_strategy(
                strategy_id,
                min_edge_bps,
                fee_bps,
                market_ids,
                build_options,
            )?;
            registered.push(RegisteredStrategy::new(strategy_id.to_string(), plugin)?);
        }

        Self::new(registered)
    }

    pub fn strategy_ids(&self) -> Vec<String> {
        self.strategies
            .iter()
            .map(|registered| registered.strategy_id.clone())
            .collect()
    }
}

impl Strategy for StrategyEngine {
    fn on_market_event(
        &mut self,
        event: &MarketEvent,
        ctx: &StrategyContext,
    ) -> Result<Vec<OpportunityEvent>, StrategyError> {
        let mut opportunities = Vec::new();

        for registered in &mut self.strategies {
            let mut out = registered.inner.on_market_event(event, ctx)?;
            debug!(
                strategy_id = %registered.strategy_id,
                emitted = out.len(),
                event_id = %event.event_id,
                "strategy plugin evaluated market event"
            );
            opportunities.append(&mut out);
        }

        Ok(opportunities)
    }
}

pub struct BookEdgeStrategy {
    strategy_id: String,
    min_edge_bps: i64,
    fee_bps: i64,
    default_ttl_ms: u64,
    next_id: u64,
}

impl BookEdgeStrategy {
    pub fn new(strategy_id: impl Into<String>, min_edge_bps: i64, fee_bps: i64) -> Self {
        Self {
            strategy_id: strategy_id.into(),
            min_edge_bps,
            fee_bps,
            default_ttl_ms: 3_000,
            next_id: 1,
        }
    }

    fn next_opportunity_id(&mut self) -> String {
        let id = self.next_id;
        self.next_id += 1;
        format!("{}-opp-{id}", self.strategy_id)
    }
}

impl Strategy for BookEdgeStrategy {
    fn on_market_event(
        &mut self,
        event: &MarketEvent,
        _ctx: &StrategyContext,
    ) -> Result<Vec<OpportunityEvent>, StrategyError> {
        let bid = event.best_bid.ok_or_else(|| {
            StrategyError::InvalidInput("best_bid missing for strategy decision".to_string())
        })?;
        let ask = event.best_ask.ok_or_else(|| {
            StrategyError::InvalidInput("best_ask missing for strategy decision".to_string())
        })?;

        if bid <= Decimal::ZERO || ask <= Decimal::ZERO {
            return Err(StrategyError::InvalidInput(
                "best_bid and best_ask must be positive".to_string(),
            ));
        }

        if ask <= bid {
            return Err(StrategyError::InvalidInput(
                "best_ask must be greater than best_bid".to_string(),
            ));
        }

        let spread = ask - bid;
        let mid = (bid + ask) / Decimal::new(2, 0);
        let spread_bps = (((ask - bid) / ask) * Decimal::new(10_000, 0))
            .round_dp(0)
            .to_i64()
            .unwrap_or(0);
        let bid_size = event.bid_size.unwrap_or(Decimal::new(1, 0));
        let ask_size = event.ask_size.unwrap_or(Decimal::new(1, 0));
        let total_size = bid_size + ask_size;
        let imbalance = if total_size > Decimal::ZERO {
            (bid_size - ask_size) / total_size
        } else {
            Decimal::ZERO
        };
        let side = if imbalance >= Decimal::ZERO {
            "buy"
        } else {
            "sell"
        };
        let entry_price = if side == "buy" { bid } else { ask };
        let target_price = mid;
        let gross_edge_bps_decimal = if side == "buy" {
            ((target_price - entry_price) / entry_price) * Decimal::new(10_000, 0)
        } else {
            ((entry_price - target_price) / entry_price) * Decimal::new(10_000, 0)
        };
        let edge_after_fee_bps_decimal = gross_edge_bps_decimal - Decimal::from(self.fee_bps);
        let edge_bps = edge_after_fee_bps_decimal.round_dp(0).to_i64().unwrap_or(0);

        let liquidity = bid_size.min(ask_size);
        let suggested_size = (liquidity * Decimal::new(25, 2))
            .max(Decimal::new(1, 1))
            .min(Decimal::new(100, 0));
        let imbalance_abs = if imbalance < Decimal::ZERO {
            -imbalance
        } else {
            imbalance
        };
        let spread_component = (Decimal::from(spread_bps).max(Decimal::ZERO)
            / Decimal::new(1_000, 0))
        .min(Decimal::new(20, 2));
        let imbalance_component = (imbalance_abs * Decimal::new(25, 2)).min(Decimal::new(25, 2));
        let liquidity_component = (liquidity / Decimal::new(200, 0)).min(Decimal::new(10, 2));
        let mut confidence =
            Decimal::new(60, 2) + spread_component + imbalance_component + liquidity_component;
        if confidence > Decimal::new(95, 2) {
            confidence = Decimal::new(95, 2);
        }

        debug!(
            event_id = %event.event_id,
            strategy_id = %self.strategy_id,
            run_id = %event.run_id,
            market_id = %event.market_id,
            ts_event_ms = event.ts_event_ms,
            best_bid = %bid,
            best_ask = %ask,
            spread = %spread,
            edge_bps,
            spread_bps,
            side = %side,
            confidence = %confidence,
            "strategy evaluated market event"
        );

        if edge_bps < self.min_edge_bps {
            return Ok(Vec::new());
        }

        let opp = OpportunityEvent {
            opportunity_id: self.next_opportunity_id(),
            run_id: event.run_id.clone(),
            strategy_id: self.strategy_id.clone(),
            market_id: event.market_id.clone(),
            edge_bps,
            confidence,
            reason: format!(
                "book-edge side={side} edge_after_fee={edge_bps}bps spread={spread_bps}bps threshold={}",
                self.min_edge_bps
            ),
            inputs: serde_json::json!({
                "event_id": event.event_id,
                "run_id": event.run_id,
                "market_id": event.market_id,
                "ts_event_ms": event.ts_event_ms,
                "source_seq": event.source_seq,
                "strategy_version": "book_edge_v1",
                "market_snapshot": {
                    "best_bid": bid,
                    "best_ask": ask,
                    "mid_price": mid,
                    "spread": spread,
                    "spread_bps": spread_bps,
                    "bid_size": bid_size,
                    "ask_size": ask_size,
                    "imbalance": imbalance,
                },
                "signal": {
                    "side": side,
                    "entry_price": entry_price,
                    "target_price": target_price,
                    "gross_edge_bps": gross_edge_bps_decimal.round_dp(0).to_i64().unwrap_or(0),
                    "edge_after_fee_bps": edge_bps,
                    "suggested_size": suggested_size,
                    "ttl_ms": self.default_ttl_ms,
                },
                "strategy_params": {
                    "min_edge_bps": self.min_edge_bps,
                    "fee_bps": self.fee_bps,
                },
            }),
            ts_decision_ms: now_ms(),
        };

        Ok(vec![opp])
    }
}

#[derive(Debug, Clone)]
struct PairLegSnapshot {
    market_id: String,
    best_bid: Decimal,
    best_ask: Decimal,
    bid_size: Decimal,
    ask_size: Decimal,
    event_id: String,
    ts_event_ms: i64,
}

impl PairLegSnapshot {
    fn from_event(event: &MarketEvent) -> Option<Self> {
        let best_bid = event.best_bid?;
        let best_ask = event.best_ask?;
        let bid_size = event.bid_size.unwrap_or(Decimal::ZERO);
        let ask_size = event.ask_size.unwrap_or(Decimal::ZERO);
        if best_bid <= Decimal::ZERO || best_ask <= Decimal::ZERO {
            return None;
        }
        Some(Self {
            market_id: event.market_id.clone(),
            best_bid,
            best_ask,
            bid_size,
            ask_size,
            event_id: event.event_id.clone(),
            ts_event_ms: event.ts_event_ms,
        })
    }
}

#[derive(Debug)]
pub struct ComplementArbStrategy {
    strategy_id: String,
    min_edge_bps: i64,
    fee_bps: i64,
    default_ttl_ms: u64,
    freshness_window_ms: i64,
    pair_market_ids: Vec<String>,
    legs: HashMap<String, PairLegSnapshot>,
    next_id: u64,
}

impl ComplementArbStrategy {
    pub fn new(
        strategy_id: impl Into<String>,
        min_edge_bps: i64,
        fee_bps: i64,
        market_ids: &[String],
    ) -> Result<Self, StrategyError> {
        let strategy_id = strategy_id.into();
        let mut pair_market_ids = Vec::new();
        for market_id in market_ids {
            let value = market_id.trim();
            if value.is_empty() {
                continue;
            }
            if pair_market_ids.iter().any(|item| item == value) {
                continue;
            }
            pair_market_ids.push(value.to_string());
            if pair_market_ids.len() == 2 {
                break;
            }
        }

        if pair_market_ids.len() < 2 {
            return Err(StrategyError::InvalidInput(format!(
                "{strategy_id} requires at least two market ids"
            )));
        }

        Ok(Self {
            strategy_id,
            min_edge_bps,
            fee_bps,
            default_ttl_ms: 2_000,
            freshness_window_ms: 5_000,
            pair_market_ids,
            legs: HashMap::new(),
            next_id: 1,
        })
    }

    fn next_opportunity_id(&mut self) -> String {
        let id = self.next_id;
        self.next_id += 1;
        format!("{}-opp-{id}", self.strategy_id)
    }
}

impl Strategy for ComplementArbStrategy {
    fn on_market_event(
        &mut self,
        event: &MarketEvent,
        _ctx: &StrategyContext,
    ) -> Result<Vec<OpportunityEvent>, StrategyError> {
        if !self.pair_market_ids.iter().any(|id| id == &event.market_id) {
            return Ok(Vec::new());
        }

        let Some(snapshot) = PairLegSnapshot::from_event(event) else {
            return Ok(Vec::new());
        };
        self.legs.insert(event.market_id.clone(), snapshot);

        let leg_a_id = self.pair_market_ids[0].clone();
        let leg_b_id = self.pair_market_ids[1].clone();
        let (Some(leg_a), Some(leg_b)) = (self.legs.get(&leg_a_id), self.legs.get(&leg_b_id))
        else {
            return Ok(Vec::new());
        };

        let leg_a = leg_a.clone();
        let leg_b = leg_b.clone();
        let freshness_gap_ms = (leg_a.ts_event_ms - leg_b.ts_event_ms).abs();
        if freshness_gap_ms > self.freshness_window_ms {
            return Ok(Vec::new());
        }

        let fee_rate = Decimal::from(self.fee_bps) / Decimal::new(10_000, 0);
        let per_leg_fee_multiplier = Decimal::ONE + fee_rate;
        let implied_cost = (leg_a.best_ask + leg_b.best_ask) * per_leg_fee_multiplier;
        let raw_edge = Decimal::ONE - implied_cost;
        let edge_bps = (raw_edge * Decimal::new(10_000, 0))
            .round_dp(0)
            .to_i64()
            .unwrap_or(0);

        if edge_bps < self.min_edge_bps {
            return Ok(Vec::new());
        }

        let (primary, hedge) = if leg_a.best_ask <= leg_b.best_ask {
            (&leg_a, &leg_b)
        } else {
            (&leg_b, &leg_a)
        };
        let entry_price = primary.best_ask;
        let target_price = (entry_price + raw_edge.max(Decimal::new(1, 4))).min(Decimal::ONE);
        let suggested_size = primary
            .ask_size
            .min(hedge.ask_size)
            .max(Decimal::new(1, 1))
            .min(Decimal::new(100, 0));

        let edge_component =
            (Decimal::from(edge_bps.max(0)) / Decimal::new(1_000, 0)).min(Decimal::new(25, 2));
        let freshness_component = if freshness_gap_ms <= 500 {
            Decimal::new(20, 2)
        } else if freshness_gap_ms <= 2_000 {
            Decimal::new(10, 2)
        } else {
            Decimal::ZERO
        };
        let mut confidence = Decimal::new(55, 2) + edge_component + freshness_component;
        if confidence > Decimal::new(95, 2) {
            confidence = Decimal::new(95, 2);
        }

        debug!(
            event_id = %event.event_id,
            strategy_id = %self.strategy_id,
            leg_a_market_id = %leg_a.market_id,
            leg_b_market_id = %leg_b.market_id,
            leg_a_best_ask = %leg_a.best_ask,
            leg_b_best_ask = %leg_b.best_ask,
            implied_cost = %implied_cost,
            edge_bps,
            freshness_gap_ms,
            "complement arbitrage strategy evaluated market pair"
        );

        let gross_edge_bps = edge_bps + self.fee_bps;
        let opportunity_id = self.next_opportunity_id();
        let bundle_id = format!("bundle-{opportunity_id}");
        let opportunity = OpportunityEvent {
            opportunity_id: opportunity_id.clone(),
            run_id: event.run_id.clone(),
            strategy_id: self.strategy_id.clone(),
            market_id: primary.market_id.clone(),
            edge_bps,
            confidence,
            reason: format!(
                "complement-arb implied_cost={} edge_after_fee={}bps threshold={}bps",
                implied_cost.round_dp(6),
                edge_bps,
                self.min_edge_bps
            ),
            inputs: serde_json::json!({
                "event_id": event.event_id,
                "run_id": event.run_id,
                "strategy_version": self.strategy_id.clone(),
                "pair": {
                    "market_ids": [leg_a.market_id, leg_b.market_id],
                    "freshness_gap_ms": freshness_gap_ms,
                    "implied_cost": implied_cost,
                    "raw_edge": raw_edge,
                },
                "legs": [
                    {
                        "market_id": leg_a.market_id,
                        "best_bid": leg_a.best_bid,
                        "best_ask": leg_a.best_ask,
                        "bid_size": leg_a.bid_size,
                        "ask_size": leg_a.ask_size,
                        "event_id": leg_a.event_id,
                        "ts_event_ms": leg_a.ts_event_ms,
                    },
                    {
                        "market_id": leg_b.market_id,
                        "best_bid": leg_b.best_bid,
                        "best_ask": leg_b.best_ask,
                        "bid_size": leg_b.bid_size,
                        "ask_size": leg_b.ask_size,
                        "event_id": leg_b.event_id,
                        "ts_event_ms": leg_b.ts_event_ms,
                    }
                ],
                "market_snapshot": {
                    "best_bid": primary.best_bid,
                    "best_ask": primary.best_ask,
                    "bid_size": primary.bid_size,
                    "ask_size": primary.ask_size,
                },
                "signal": {
                    "side": "buy",
                    "entry_price": entry_price,
                    "target_price": target_price,
                    "gross_edge_bps": gross_edge_bps,
                    "edge_after_fee_bps": edge_bps,
                    "suggested_size": suggested_size,
                    "ttl_ms": self.default_ttl_ms,
                    "bundle_legs": [
                        {
                            "market_id": leg_a.market_id,
                            "side": "buy",
                            "entry_price": leg_a.best_ask,
                            "gross_edge_bps": gross_edge_bps,
                            "edge_after_fee_bps": edge_bps,
                            "suggested_size": suggested_size,
                            "ttl_ms": self.default_ttl_ms,
                            "market_snapshot": {
                                "best_bid": leg_a.best_bid,
                                "best_ask": leg_a.best_ask,
                                "bid_size": leg_a.bid_size,
                                "ask_size": leg_a.ask_size,
                            }
                        },
                        {
                            "market_id": leg_b.market_id,
                            "side": "buy",
                            "entry_price": leg_b.best_ask,
                            "gross_edge_bps": gross_edge_bps,
                            "edge_after_fee_bps": edge_bps,
                            "suggested_size": suggested_size,
                            "ttl_ms": self.default_ttl_ms,
                            "market_snapshot": {
                                "best_bid": leg_b.best_bid,
                                "best_ask": leg_b.best_ask,
                                "bid_size": leg_b.bid_size,
                                "ask_size": leg_b.ask_size,
                            }
                        }
                    ],
                },
                "strategy_params": {
                    "min_edge_bps": self.min_edge_bps,
                    "fee_bps": self.fee_bps,
                    "freshness_window_ms": self.freshness_window_ms,
                },
                "bundle": {
                    "bundle_id": bundle_id,
                    "atomicity": "all_or_cancel",
                },
                "execution_note": "bundle-ready opportunity for multi-leg execution"
            }),
            ts_decision_ms: now_ms(),
        };

        Ok(vec![opportunity])
    }
}

#[derive(Debug)]
pub struct CloseoutProbStrategy {
    strategy_id: String,
    fee_bps: i64,
    default_ttl_ms: u64,
    closeout_window_ms: i64,
    probability_entry_min: Decimal,
    probability_entry_max: Decimal,
    probability_exit: Decimal,
    assumed_probability: Decimal,
    pair_market_ids: Vec<String>,
    market_end_ts_ms: HashMap<String, i64>,
    legs: HashMap<String, PairLegSnapshot>,
    active_positions: HashMap<String, CloseoutPosition>,
    completed_markets: HashSet<String>,
    next_id: u64,
}

#[derive(Debug, Clone)]
struct CloseoutPosition {
    entry_price: Decimal,
    suggested_size: Decimal,
    opened_ts_ms: i64,
    closeout_end_ts_ms: i64,
}

impl CloseoutProbStrategy {
    pub fn new(
        strategy_id: impl Into<String>,
        fee_bps: i64,
        market_ids: &[String],
        closeout_end_ts_ms: &HashMap<String, i64>,
    ) -> Result<Self, StrategyError> {
        let mut pair_market_ids = Vec::new();
        for market_id in market_ids {
            let value = market_id.trim();
            if value.is_empty() {
                continue;
            }
            if pair_market_ids.iter().any(|item| item == value) {
                continue;
            }
            pair_market_ids.push(value.to_string());
            if pair_market_ids.len() == 2 {
                break;
            }
        }

        if pair_market_ids.len() < 2 {
            return Err(StrategyError::InvalidInput(
                "closeout_prob_v1 requires at least two market ids".to_string(),
            ));
        }

        let mut market_end_ts_ms = HashMap::new();
        for market_id in &pair_market_ids {
            let Some(end_ts_ms) = closeout_end_ts_ms.get(market_id).copied() else {
                return Err(StrategyError::InvalidInput(format!(
                    "closeout_prob_v1 missing end timestamp for market id={market_id}"
                )));
            };
            market_end_ts_ms.insert(market_id.clone(), end_ts_ms);
        }

        Ok(Self {
            strategy_id: strategy_id.into(),
            fee_bps,
            default_ttl_ms: 2_000,
            closeout_window_ms: 2 * 60 * 60 * 1_000,
            probability_entry_min: Decimal::new(80, 2),
            probability_entry_max: Decimal::new(98, 2),
            probability_exit: Decimal::new(99, 2),
            assumed_probability: Decimal::ONE,
            pair_market_ids,
            market_end_ts_ms,
            legs: HashMap::new(),
            active_positions: HashMap::new(),
            completed_markets: HashSet::new(),
            next_id: 1,
        })
    }

    fn next_opportunity_id(&mut self) -> String {
        let id = self.next_id;
        self.next_id += 1;
        format!("{}-opp-{id}", self.strategy_id)
    }
}

impl Strategy for CloseoutProbStrategy {
    fn on_market_event(
        &mut self,
        event: &MarketEvent,
        _ctx: &StrategyContext,
    ) -> Result<Vec<OpportunityEvent>, StrategyError> {
        if !self.pair_market_ids.iter().any(|id| id == &event.market_id) {
            return Ok(Vec::new());
        }

        let Some(snapshot) = PairLegSnapshot::from_event(event) else {
            return Ok(Vec::new());
        };
        self.legs.insert(event.market_id.clone(), snapshot);

        let leg_a_id = self.pair_market_ids[0].clone();
        let leg_b_id = self.pair_market_ids[1].clone();
        let (Some(leg_a), Some(leg_b)) = (self.legs.get(&leg_a_id), self.legs.get(&leg_b_id))
        else {
            return Ok(Vec::new());
        };

        let leg_a = leg_a.clone();
        let leg_b = leg_b.clone();

        let leg_a_end_ts_ms = self
            .market_end_ts_ms
            .get(&leg_a_id)
            .copied()
            .ok_or_else(|| {
                StrategyError::InvalidInput(format!(
                    "closeout_prob_v1 missing end timestamp for market id={leg_a_id}"
                ))
            })?;
        let leg_b_end_ts_ms = self
            .market_end_ts_ms
            .get(&leg_b_id)
            .copied()
            .ok_or_else(|| {
                StrategyError::InvalidInput(format!(
                    "closeout_prob_v1 missing end timestamp for market id={leg_b_id}"
                ))
            })?;

        let end_ts_ms = leg_a_end_ts_ms.min(leg_b_end_ts_ms);
        let time_to_end_ms = end_ts_ms - event.ts_event_ms;
        if time_to_end_ms <= 0 || time_to_end_ms > self.closeout_window_ms {
            return Ok(Vec::new());
        }

        let mid_leg_a = (leg_a.best_bid + leg_a.best_ask) / Decimal::new(2, 0);
        let mid_leg_b = (leg_b.best_bid + leg_b.best_ask) / Decimal::new(2, 0);
        let denominator = mid_leg_a + mid_leg_b;
        if denominator <= Decimal::ZERO {
            return Ok(Vec::new());
        }

        let prob_leg_a = mid_leg_a / denominator;
        let prob_leg_b = mid_leg_b / denominator;
        let (dominant_leg, dominant_prob, hedge_leg, hedge_prob) = if prob_leg_a >= prob_leg_b {
            (&leg_a, prob_leg_a, &leg_b, prob_leg_b)
        } else {
            (&leg_b, prob_leg_b, &leg_a, prob_leg_a)
        };

        let fee_rate = Decimal::from(self.fee_bps) / Decimal::new(10_000, 0);
        let maybe_exit = self
            .active_positions
            .get(&leg_a.market_id)
            .cloned()
            .map(|position| (&leg_a, prob_leg_a, position))
            .or_else(|| {
                self.active_positions
                    .get(&leg_b.market_id)
                    .cloned()
                    .map(|position| (&leg_b, prob_leg_b, position))
            });
        if let Some((exit_leg, exit_prob, position)) = maybe_exit {
            if exit_prob >= self.probability_exit
                || event.ts_event_ms >= position.closeout_end_ts_ms
            {
                self.active_positions.remove(&exit_leg.market_id);
                self.completed_markets.insert(exit_leg.market_id.clone());

                let exit_price = exit_leg.best_bid;
                if exit_price <= Decimal::ZERO {
                    return Ok(Vec::new());
                }
                let gross_edge = exit_price - position.entry_price;
                let gross_edge_bps = if position.entry_price > Decimal::ZERO {
                    ((gross_edge / position.entry_price) * Decimal::new(10_000, 0))
                        .round_dp(0)
                        .to_i64()
                        .unwrap_or(0)
                } else {
                    0
                };
                let edge_bps = gross_edge_bps - self.fee_bps;
                let opportunity_id = self.next_opportunity_id();

                debug!(
                    event_id = %event.event_id,
                    strategy_id = %self.strategy_id,
                    exit_market_id = %exit_leg.market_id,
                    exit_prob = %exit_prob.round_dp(6),
                    exit_best_bid = %exit_leg.best_bid,
                    entry_price = %position.entry_price,
                    edge_bps,
                    "closeout probability strategy emitted early exit signal"
                );

                let opportunity = OpportunityEvent {
                    opportunity_id,
                    run_id: event.run_id.clone(),
                    strategy_id: self.strategy_id.clone(),
                    market_id: exit_leg.market_id.clone(),
                    edge_bps,
                    confidence: exit_prob.min(Decimal::new(100, 2)),
                    reason: format!(
                        "closeout-prob exit prob={} threshold={} entry_price={} exit_price={} edge_after_fee={}bps",
                        exit_prob.round_dp(6),
                        self.probability_exit.round_dp(2),
                        position.entry_price.round_dp(6),
                        exit_price.round_dp(6),
                        edge_bps
                    ),
                    inputs: serde_json::json!({
                        "event_id": event.event_id,
                        "run_id": event.run_id,
                        "strategy_version": "closeout_prob_v1",
                        "pair": {
                            "market_ids": [leg_a.market_id, leg_b.market_id],
                            "dominant_market_id": dominant_leg.market_id,
                            "hedge_market_id": hedge_leg.market_id,
                            "prob_leg_a": prob_leg_a,
                            "prob_leg_b": prob_leg_b,
                            "dominant_prob": dominant_prob,
                            "hedge_prob": hedge_prob,
                            "end_ts_ms": end_ts_ms,
                            "time_to_end_ms": time_to_end_ms,
                        },
                        "position": {
                            "opened_ts_ms": position.opened_ts_ms,
                            "entry_price": position.entry_price,
                            "closeout_end_ts_ms": position.closeout_end_ts_ms,
                        },
                        "market_snapshot": {
                            "best_bid": exit_leg.best_bid,
                            "best_ask": exit_leg.best_ask,
                            "bid_size": exit_leg.bid_size,
                            "ask_size": exit_leg.ask_size,
                        },
                        "signal": {
                            "side": "sell",
                            "entry_price": exit_price,
                            "target_price": self.assumed_probability,
                            "gross_edge_bps": gross_edge_bps,
                            "edge_after_fee_bps": edge_bps,
                            "suggested_size": position.suggested_size,
                            "ttl_ms": self.default_ttl_ms,
                        },
                        "strategy_params": {
                            "assumed_probability": self.assumed_probability,
                            "entry_probability_min": self.probability_entry_min,
                            "entry_probability_max": self.probability_entry_max,
                            "exit_probability": self.probability_exit,
                            "closeout_window_ms": self.closeout_window_ms,
                            "fee_bps": self.fee_bps,
                        },
                    }),
                    ts_decision_ms: now_ms(),
                };

                return Ok(vec![opportunity]);
            }
        }

        if dominant_prob <= self.probability_entry_min
            || dominant_prob >= self.probability_entry_max
        {
            return Ok(Vec::new());
        }
        if self.active_positions.contains_key(&dominant_leg.market_id)
            || self.completed_markets.contains(&dominant_leg.market_id)
        {
            return Ok(Vec::new());
        }
        let gross_edge = self.assumed_probability - dominant_leg.best_ask;
        let raw_edge =
            self.assumed_probability - (dominant_leg.best_ask * (Decimal::ONE + fee_rate));
        if raw_edge <= Decimal::ZERO {
            return Ok(Vec::new());
        }

        let gross_edge_bps = (gross_edge * Decimal::new(10_000, 0))
            .round_dp(0)
            .to_i64()
            .unwrap_or(0);
        let edge_bps = (raw_edge * Decimal::new(10_000, 0))
            .round_dp(0)
            .to_i64()
            .unwrap_or(0);
        let suggested_size = Decimal::ONE;
        let confidence = dominant_prob.min(Decimal::new(99, 2));
        let opportunity_id = self.next_opportunity_id();

        debug!(
            event_id = %event.event_id,
            strategy_id = %self.strategy_id,
            dominant_market_id = %dominant_leg.market_id,
            dominant_prob = %dominant_prob.round_dp(6),
            dominant_best_ask = %dominant_leg.best_ask,
            hedge_market_id = %hedge_leg.market_id,
            hedge_prob = %hedge_prob.round_dp(6),
            time_to_end_ms,
            edge_bps,
            "closeout probability strategy evaluated market pair"
        );

        let opportunity = OpportunityEvent {
            opportunity_id: opportunity_id.clone(),
            run_id: event.run_id.clone(),
            strategy_id: self.strategy_id.clone(),
            market_id: dominant_leg.market_id.clone(),
            edge_bps,
            confidence,
            reason: format!(
                "closeout-prob entry dominant_prob={} range=({}, {}) edge_after_fee={}bps",
                dominant_prob.round_dp(6),
                self.probability_entry_min.round_dp(2),
                self.probability_entry_max.round_dp(2),
                edge_bps,
            ),
            inputs: serde_json::json!({
                "event_id": event.event_id,
                "run_id": event.run_id,
                "strategy_version": "closeout_prob_v1",
                "pair": {
                    "market_ids": [leg_a.market_id, leg_b.market_id],
                    "dominant_market_id": dominant_leg.market_id,
                    "hedge_market_id": hedge_leg.market_id,
                    "prob_leg_a": prob_leg_a,
                    "prob_leg_b": prob_leg_b,
                    "dominant_prob": dominant_prob,
                    "hedge_prob": hedge_prob,
                    "end_ts_ms": end_ts_ms,
                    "time_to_end_ms": time_to_end_ms,
                },
                "legs": [
                    {
                        "market_id": leg_a.market_id,
                        "best_bid": leg_a.best_bid,
                        "best_ask": leg_a.best_ask,
                        "bid_size": leg_a.bid_size,
                        "ask_size": leg_a.ask_size,
                        "event_id": leg_a.event_id,
                        "ts_event_ms": leg_a.ts_event_ms,
                    },
                    {
                        "market_id": leg_b.market_id,
                        "best_bid": leg_b.best_bid,
                        "best_ask": leg_b.best_ask,
                        "bid_size": leg_b.bid_size,
                        "ask_size": leg_b.ask_size,
                        "event_id": leg_b.event_id,
                        "ts_event_ms": leg_b.ts_event_ms,
                    }
                ],
                "market_snapshot": {
                    "best_bid": dominant_leg.best_bid,
                    "best_ask": dominant_leg.best_ask,
                    "bid_size": dominant_leg.bid_size,
                    "ask_size": dominant_leg.ask_size,
                },
                "signal": {
                    "side": "buy",
                    "entry_price": dominant_leg.best_ask,
                    "target_price": self.assumed_probability,
                    "gross_edge_bps": gross_edge_bps,
                    "edge_after_fee_bps": edge_bps,
                    "suggested_size": suggested_size,
                    "ttl_ms": self.default_ttl_ms,
                },
                "strategy_params": {
                    "assumed_probability": self.assumed_probability,
                    "entry_probability_min": self.probability_entry_min,
                    "entry_probability_max": self.probability_entry_max,
                    "exit_probability": self.probability_exit,
                    "closeout_window_ms": self.closeout_window_ms,
                    "fee_bps": self.fee_bps,
                },
            }),
            ts_decision_ms: now_ms(),
        };

        self.active_positions.insert(
            dominant_leg.market_id.clone(),
            CloseoutPosition {
                entry_price: dominant_leg.best_ask,
                suggested_size,
                opened_ts_ms: event.ts_event_ms,
                closeout_end_ts_ms: end_ts_ms,
            },
        );

        Ok(vec![opportunity])
    }
}

pub fn build_builtin_strategy(
    strategy_id: &str,
    min_edge_bps: i64,
    fee_bps: i64,
    market_ids: &[String],
    build_options: &StrategyBuildOptions,
) -> Result<BoxedStrategy, StrategyError> {
    match strategy_id {
        "placeholder_v1" | "book_edge_v1" => Ok(Box::new(BookEdgeStrategy::new(
            strategy_id.to_string(),
            min_edge_bps,
            fee_bps,
        ))),
        "complement_arb_v1" | "complement_arb_mid_v1" | "complement_arb_5m_v1" => Ok(Box::new(
            ComplementArbStrategy::new(strategy_id.to_string(), min_edge_bps, fee_bps, market_ids)?,
        )),
        "closeout_prob_v1" => Ok(Box::new(CloseoutProbStrategy::new(
            strategy_id.to_string(),
            fee_bps,
            market_ids,
            &build_options.closeout_end_ts_ms,
        )?)),
        _ => Err(StrategyError::InvalidInput(format!(
            "unknown built-in strategy id: {strategy_id}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use domain::{DataSource, MarketEvent, OpportunitySide};

    struct FixedStrategy {
        id: String,
    }

    impl Strategy for FixedStrategy {
        fn on_market_event(
            &mut self,
            event: &MarketEvent,
            _ctx: &StrategyContext,
        ) -> Result<Vec<OpportunityEvent>, StrategyError> {
            Ok(vec![OpportunityEvent {
                opportunity_id: format!("{}-fixed", self.id),
                run_id: event.run_id.clone(),
                strategy_id: self.id.clone(),
                market_id: event.market_id.clone(),
                edge_bps: 10,
                confidence: Decimal::new(100, 2),
                reason: "fixed strategy".to_string(),
                inputs: serde_json::json!({ "event_id": event.event_id }),
                ts_decision_ms: 1,
            }])
        }
    }

    #[test]
    fn emits_opportunity_on_positive_edge() {
        let mut strategy = BookEdgeStrategy::new("placeholder_v1", 1, 0);
        let event = MarketEvent {
            event_id: "e1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "m1".to_string(),
            outcome_id: None,
            best_bid: Some(Decimal::new(50, 2)),
            best_ask: Some(Decimal::new(51, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(20, 0)),
            ask_size: Some(Decimal::new(10, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(1),
            recovery_applied: false,
            ts_event_ms: 1,
            ts_ingest_ms: 2,
        };

        let out = strategy
            .on_market_event(
                &event,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("strategy should succeed");

        assert_eq!(out.len(), 1);
        assert_eq!(out[0].strategy_id, "placeholder_v1");
        assert!(out[0].opportunity_id.starts_with("placeholder_v1-opp-"));
        assert!(out[0].edge_bps >= 1);
        let payload = out[0].typed_payload();
        assert!(
            payload.signal.entry_price.is_some(),
            "entry_price should be persisted in typed payload"
        );
    }

    #[test]
    fn no_op_when_edge_below_threshold() {
        let mut strategy = BookEdgeStrategy::new("placeholder_v1", 500, 0);
        let event = MarketEvent {
            event_id: "e2".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "m1".to_string(),
            outcome_id: None,
            best_bid: Some(Decimal::new(50, 2)),
            best_ask: Some(Decimal::new(51, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(10, 0)),
            ask_size: Some(Decimal::new(10, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(2),
            recovery_applied: false,
            ts_event_ms: 2,
            ts_ingest_ms: 3,
        };

        let out = strategy
            .on_market_event(
                &event,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("strategy should succeed");

        assert!(out.is_empty(), "high threshold should suppress opportunity");
    }

    #[test]
    fn returns_error_on_invalid_crossed_book_input() {
        let mut strategy = BookEdgeStrategy::new("placeholder_v1", 1, 0);
        let event = MarketEvent {
            event_id: "e3".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "m1".to_string(),
            outcome_id: None,
            best_bid: Some(Decimal::new(52, 2)),
            best_ask: Some(Decimal::new(51, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(10, 0)),
            ask_size: Some(Decimal::new(10, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(3),
            recovery_applied: false,
            ts_event_ms: 3,
            ts_ingest_ms: 4,
        };

        let err = strategy
            .on_market_event(
                &event,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect_err("crossed book should fail");
        assert!(err
            .to_string()
            .contains("best_ask must be greater than best_bid"));
    }

    #[test]
    fn market_state_store_hydrates_incremental_event() {
        let mut store = MarketStateStore::new();
        let snapshot = MarketEvent {
            event_id: "snapshot-1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Rest,
            market_id: "m1".to_string(),
            outcome_id: Some("yes".to_string()),
            best_bid: Some(Decimal::new(45, 2)),
            best_ask: Some(Decimal::new(55, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(10, 0)),
            ask_size: Some(Decimal::new(12, 0)),
            book_bids: vec![domain::OrderBookLevel {
                price: Decimal::new(45, 2),
                size: Decimal::new(10, 0),
            }],
            book_asks: vec![domain::OrderBookLevel {
                price: Decimal::new(55, 2),
                size: Decimal::new(12, 0),
            }],
            source_seq: None,
            recovery_applied: false,
            ts_event_ms: 1,
            ts_ingest_ms: 2,
        };
        let _hydrated_snapshot = store.apply_event(&snapshot);

        let incremental = MarketEvent {
            event_id: "delta-1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "m1".to_string(),
            outcome_id: None,
            best_bid: Some(Decimal::new(46, 2)),
            best_ask: Some(Decimal::new(56, 2)),
            last_trade: Some(Decimal::new(56, 2)),
            bid_size: None,
            ask_size: Some(Decimal::new(9, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: None,
            recovery_applied: false,
            ts_event_ms: 3,
            ts_ingest_ms: 4,
        };

        let hydrated = store.apply_event(&incremental);
        assert_eq!(hydrated.best_bid, Some(Decimal::new(46, 2)));
        assert_eq!(hydrated.best_ask, Some(Decimal::new(56, 2)));
        assert_eq!(hydrated.ask_size, Some(Decimal::new(9, 0)));
        assert_eq!(hydrated.bid_size, Some(Decimal::new(10, 0)));
        assert_eq!(hydrated.book_bids.len(), 1);
        assert_eq!(hydrated.book_asks.len(), 1);
        assert_eq!(hydrated.outcome_id.as_deref(), Some("yes"));
    }

    #[test]
    fn strategy_engine_builds_from_builtin_ids() {
        let mut engine = StrategyEngine::from_builtin_ids(
            &["placeholder_v1".to_string()],
            1,
            0,
            &["m1".to_string()],
            &StrategyBuildOptions::default(),
        )
        .expect("strategy engine should build");
        let event = MarketEvent {
            event_id: "e1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "m1".to_string(),
            outcome_id: None,
            best_bid: Some(Decimal::new(50, 2)),
            best_ask: Some(Decimal::new(51, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(15, 0)),
            ask_size: Some(Decimal::new(20, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(1),
            recovery_applied: false,
            ts_event_ms: 1,
            ts_ingest_ms: 2,
        };

        let out = engine
            .on_market_event(
                &event,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("strategy engine should run");
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].strategy_id, "placeholder_v1");
        assert_eq!(engine.strategy_ids(), vec!["placeholder_v1".to_string()]);
    }

    #[test]
    fn strategy_engine_builds_split_complement_builtin_ids() {
        let mut engine = StrategyEngine::from_builtin_ids(
            &[
                "complement_arb_mid_v1".to_string(),
                "complement_arb_5m_v1".to_string(),
            ],
            1,
            0,
            &["yes-token".to_string(), "no-token".to_string()],
            &StrategyBuildOptions::default(),
        )
        .expect("split complement strategies should build");
        assert_eq!(
            engine.strategy_ids(),
            vec![
                "complement_arb_mid_v1".to_string(),
                "complement_arb_5m_v1".to_string(),
            ]
        );

        let yes = MarketEvent {
            event_id: "yes-1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "yes-token".to_string(),
            outcome_id: Some("yes".to_string()),
            best_bid: Some(Decimal::new(42, 2)),
            best_ask: Some(Decimal::new(43, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(20, 0)),
            ask_size: Some(Decimal::new(20, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(1),
            recovery_applied: false,
            ts_event_ms: 1_000,
            ts_ingest_ms: 1_010,
        };
        let no = MarketEvent {
            event_id: "no-1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "no-token".to_string(),
            outcome_id: Some("no".to_string()),
            best_bid: Some(Decimal::new(54, 2)),
            best_ask: Some(Decimal::new(55, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(15, 0)),
            ask_size: Some(Decimal::new(15, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(2),
            recovery_applied: false,
            ts_event_ms: 1_100,
            ts_ingest_ms: 1_110,
        };

        let first = engine
            .on_market_event(
                &yes,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("first leg should succeed");
        assert!(first.is_empty(), "single leg should not emit");

        let second = engine
            .on_market_event(
                &no,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("second leg should succeed");
        assert_eq!(second.len(), 2);

        let strategy_ids: HashSet<&str> =
            second.iter().map(|opp| opp.strategy_id.as_str()).collect();
        assert_eq!(
            strategy_ids,
            HashSet::from(["complement_arb_mid_v1", "complement_arb_5m_v1"])
        );
        for opp in &second {
            let version = opp.typed_payload().strategy_version;
            assert_eq!(version.as_deref(), Some(opp.strategy_id.as_str()));
        }
    }

    #[test]
    fn strategy_engine_rejects_unknown_builtin_id() {
        let err = match StrategyEngine::from_builtin_ids(
            &["unknown_v1".to_string()],
            1,
            0,
            &["m1".to_string()],
            &StrategyBuildOptions::default(),
        ) {
            Ok(_) => panic!("unknown strategy id should fail"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("unknown built-in strategy id"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn strategy_engine_supports_manual_plugin_replacement() {
        let plugin = RegisteredStrategy::new(
            "fixed_v1",
            Box::new(FixedStrategy {
                id: "fixed_v1".to_string(),
            }),
        )
        .expect("registered strategy should succeed");
        let mut engine = StrategyEngine::new(vec![plugin]).expect("engine should build");

        let event = MarketEvent {
            event_id: "e1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "m1".to_string(),
            outcome_id: None,
            best_bid: Some(Decimal::new(50, 2)),
            best_ask: Some(Decimal::new(51, 2)),
            last_trade: None,
            bid_size: None,
            ask_size: None,
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(1),
            recovery_applied: false,
            ts_event_ms: 1,
            ts_ingest_ms: 2,
        };

        let out = engine
            .on_market_event(
                &event,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("engine should run");
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].strategy_id, "fixed_v1");
        assert_eq!(out[0].opportunity_id, "fixed_v1-fixed");
    }

    #[test]
    fn complement_arb_strategy_emits_opportunity_when_implied_cost_below_one() {
        let mut strategy = ComplementArbStrategy::new(
            "complement_arb_v1",
            1,
            0,
            &["yes-token".to_string(), "no-token".to_string()],
        )
        .expect("strategy should build");

        let yes = MarketEvent {
            event_id: "yes-1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "yes-token".to_string(),
            outcome_id: Some("yes".to_string()),
            best_bid: Some(Decimal::new(42, 2)),
            best_ask: Some(Decimal::new(43, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(20, 0)),
            ask_size: Some(Decimal::new(20, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(1),
            recovery_applied: false,
            ts_event_ms: 1_000,
            ts_ingest_ms: 1_010,
        };
        let no = MarketEvent {
            event_id: "no-1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "no-token".to_string(),
            outcome_id: Some("no".to_string()),
            best_bid: Some(Decimal::new(54, 2)),
            best_ask: Some(Decimal::new(55, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(15, 0)),
            ask_size: Some(Decimal::new(15, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(2),
            recovery_applied: false,
            ts_event_ms: 1_100,
            ts_ingest_ms: 1_110,
        };

        let out_first = strategy
            .on_market_event(
                &yes,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("first leg should succeed");
        assert!(
            out_first.is_empty(),
            "single leg should not emit pair opportunity"
        );

        let out_second = strategy
            .on_market_event(
                &no,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("second leg should succeed");
        assert_eq!(out_second.len(), 1);
        assert_eq!(out_second[0].strategy_id, "complement_arb_v1");
        assert!(
            out_second[0].edge_bps > 0,
            "implied cost below 1 should yield positive edge"
        );
    }

    #[test]
    fn complement_arb_strategy_no_op_when_edge_below_threshold() {
        let mut strategy = ComplementArbStrategy::new(
            "complement_arb_v1",
            150,
            0,
            &["yes-token".to_string(), "no-token".to_string()],
        )
        .expect("strategy should build");

        let yes = MarketEvent {
            event_id: "yes-1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "yes-token".to_string(),
            outcome_id: Some("yes".to_string()),
            best_bid: Some(Decimal::new(49, 2)),
            best_ask: Some(Decimal::new(50, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(10, 0)),
            ask_size: Some(Decimal::new(10, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(1),
            recovery_applied: false,
            ts_event_ms: 1_000,
            ts_ingest_ms: 1_010,
        };
        let no = MarketEvent {
            event_id: "no-1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "no-token".to_string(),
            outcome_id: Some("no".to_string()),
            best_bid: Some(Decimal::new(49, 2)),
            best_ask: Some(Decimal::new(50, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(10, 0)),
            ask_size: Some(Decimal::new(10, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(2),
            recovery_applied: false,
            ts_event_ms: 1_100,
            ts_ingest_ms: 1_110,
        };

        let _ = strategy
            .on_market_event(
                &yes,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("first leg should succeed");
        let out = strategy
            .on_market_event(
                &no,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("second leg should succeed");
        assert!(
            out.is_empty(),
            "high threshold should suppress weak complement edge"
        );
    }

    #[test]
    fn complement_arb_strategy_requires_two_market_ids() {
        let err = ComplementArbStrategy::new("complement_arb_v1", 1, 0, &["only-one".to_string()])
            .expect_err("missing second market id should fail");
        assert!(err.to_string().contains("requires at least two market ids"));
    }

    #[test]
    fn closeout_prob_strategy_emits_when_inside_window_and_probability_above_threshold() {
        let mut end_ts_map = std::collections::HashMap::new();
        end_ts_map.insert("yes-token".to_string(), 2 * 60 * 60 * 1_000);
        end_ts_map.insert("no-token".to_string(), 2 * 60 * 60 * 1_000);

        let mut strategy = CloseoutProbStrategy::new(
            "closeout_prob_v1",
            0,
            &["yes-token".to_string(), "no-token".to_string()],
            &end_ts_map,
        )
        .expect("strategy should build");

        let yes = MarketEvent {
            event_id: "yes-1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "yes-token".to_string(),
            outcome_id: Some("yes".to_string()),
            best_bid: Some(Decimal::new(81, 2)),
            best_ask: Some(Decimal::new(82, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(20, 0)),
            ask_size: Some(Decimal::new(20, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(1),
            recovery_applied: false,
            ts_event_ms: 30 * 60 * 1_000,
            ts_ingest_ms: 30 * 60 * 1_000 + 10,
        };
        let no = MarketEvent {
            event_id: "no-1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "no-token".to_string(),
            outcome_id: Some("no".to_string()),
            best_bid: Some(Decimal::new(17, 2)),
            best_ask: Some(Decimal::new(18, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(15, 0)),
            ask_size: Some(Decimal::new(15, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(2),
            recovery_applied: false,
            ts_event_ms: 30 * 60 * 1_000 + 100,
            ts_ingest_ms: 30 * 60 * 1_000 + 110,
        };

        let first = strategy
            .on_market_event(
                &yes,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("first leg should succeed");
        assert!(first.is_empty(), "single leg should not emit");

        let second = strategy
            .on_market_event(
                &no,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("second leg should succeed");
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].strategy_id, "closeout_prob_v1");
        assert_eq!(second[0].market_id, "yes-token");
        assert!(second[0].edge_bps > 0);
    }

    #[test]
    fn closeout_prob_strategy_no_op_when_probability_below_threshold() {
        let mut end_ts_map = std::collections::HashMap::new();
        end_ts_map.insert("yes-token".to_string(), 2 * 60 * 60 * 1_000);
        end_ts_map.insert("no-token".to_string(), 2 * 60 * 60 * 1_000);
        let mut strategy = CloseoutProbStrategy::new(
            "closeout_prob_v1",
            0,
            &["yes-token".to_string(), "no-token".to_string()],
            &end_ts_map,
        )
        .expect("strategy should build");

        let yes = MarketEvent {
            event_id: "yes-1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "yes-token".to_string(),
            outcome_id: Some("yes".to_string()),
            best_bid: Some(Decimal::new(53, 2)),
            best_ask: Some(Decimal::new(54, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(20, 0)),
            ask_size: Some(Decimal::new(20, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(1),
            recovery_applied: false,
            ts_event_ms: 30 * 60 * 1_000,
            ts_ingest_ms: 30 * 60 * 1_000 + 10,
        };
        let no = MarketEvent {
            event_id: "no-1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "no-token".to_string(),
            outcome_id: Some("no".to_string()),
            best_bid: Some(Decimal::new(46, 2)),
            best_ask: Some(Decimal::new(47, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(15, 0)),
            ask_size: Some(Decimal::new(15, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(2),
            recovery_applied: false,
            ts_event_ms: 30 * 60 * 1_000 + 100,
            ts_ingest_ms: 30 * 60 * 1_000 + 110,
        };

        let _ = strategy
            .on_market_event(
                &yes,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("first leg should succeed");
        let out = strategy
            .on_market_event(
                &no,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("second leg should succeed");
        assert!(
            out.is_empty(),
            "dominant leg probability should be below 0.8"
        );
    }

    #[test]
    fn closeout_prob_strategy_no_op_when_outside_closeout_window() {
        let mut end_ts_map = std::collections::HashMap::new();
        end_ts_map.insert("yes-token".to_string(), 5 * 60 * 60 * 1_000);
        end_ts_map.insert("no-token".to_string(), 5 * 60 * 60 * 1_000);
        let mut strategy = CloseoutProbStrategy::new(
            "closeout_prob_v1",
            0,
            &["yes-token".to_string(), "no-token".to_string()],
            &end_ts_map,
        )
        .expect("strategy should build");

        let yes = MarketEvent {
            event_id: "yes-1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "yes-token".to_string(),
            outcome_id: Some("yes".to_string()),
            best_bid: Some(Decimal::new(81, 2)),
            best_ask: Some(Decimal::new(82, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(20, 0)),
            ask_size: Some(Decimal::new(20, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(1),
            recovery_applied: false,
            ts_event_ms: 30 * 60 * 1_000,
            ts_ingest_ms: 30 * 60 * 1_000 + 10,
        };
        let no = MarketEvent {
            event_id: "no-1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "no-token".to_string(),
            outcome_id: Some("no".to_string()),
            best_bid: Some(Decimal::new(17, 2)),
            best_ask: Some(Decimal::new(18, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(15, 0)),
            ask_size: Some(Decimal::new(15, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(2),
            recovery_applied: false,
            ts_event_ms: 30 * 60 * 1_000 + 100,
            ts_ingest_ms: 30 * 60 * 1_000 + 110,
        };

        let _ = strategy
            .on_market_event(
                &yes,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("first leg should succeed");
        let out = strategy
            .on_market_event(
                &no,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("second leg should succeed");
        assert!(out.is_empty(), "outside 2h closeout window should be no-op");
    }

    #[test]
    fn closeout_prob_strategy_no_op_when_post_fee_edge_not_positive() {
        let mut end_ts_map = std::collections::HashMap::new();
        end_ts_map.insert("yes-token".to_string(), 2 * 60 * 60 * 1_000);
        end_ts_map.insert("no-token".to_string(), 2 * 60 * 60 * 1_000);
        let mut strategy = CloseoutProbStrategy::new(
            "closeout_prob_v1",
            20,
            &["yes-token".to_string(), "no-token".to_string()],
            &end_ts_map,
        )
        .expect("strategy should build");

        let yes = MarketEvent {
            event_id: "yes-1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "yes-token".to_string(),
            outcome_id: Some("yes".to_string()),
            best_bid: Some(Decimal::new(99, 3)),
            best_ask: Some(Decimal::new(999, 3)),
            last_trade: None,
            bid_size: Some(Decimal::new(20, 0)),
            ask_size: Some(Decimal::new(20, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(1),
            recovery_applied: false,
            ts_event_ms: 30 * 60 * 1_000,
            ts_ingest_ms: 30 * 60 * 1_000 + 10,
        };
        let no = MarketEvent {
            event_id: "no-1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "no-token".to_string(),
            outcome_id: Some("no".to_string()),
            best_bid: Some(Decimal::new(5, 4)),
            best_ask: Some(Decimal::new(1, 3)),
            last_trade: None,
            bid_size: Some(Decimal::new(15, 0)),
            ask_size: Some(Decimal::new(15, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(2),
            recovery_applied: false,
            ts_event_ms: 30 * 60 * 1_000 + 100,
            ts_ingest_ms: 30 * 60 * 1_000 + 110,
        };

        let _ = strategy
            .on_market_event(
                &yes,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("first leg should succeed");
        let out = strategy
            .on_market_event(
                &no,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("second leg should succeed");
        assert!(out.is_empty(), "post-fee edge <= 0 should be no-op");
    }

    #[test]
    fn closeout_prob_strategy_no_op_when_probability_above_entry_ceiling() {
        let mut end_ts_map = std::collections::HashMap::new();
        end_ts_map.insert("yes-token".to_string(), 2 * 60 * 60 * 1_000);
        end_ts_map.insert("no-token".to_string(), 2 * 60 * 60 * 1_000);
        let mut strategy = CloseoutProbStrategy::new(
            "closeout_prob_v1",
            0,
            &["yes-token".to_string(), "no-token".to_string()],
            &end_ts_map,
        )
        .expect("strategy should build");

        let yes = MarketEvent {
            event_id: "yes-hi-1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "yes-token".to_string(),
            outcome_id: Some("yes".to_string()),
            best_bid: Some(Decimal::new(984, 3)),
            best_ask: Some(Decimal::new(985, 3)),
            last_trade: None,
            bid_size: Some(Decimal::new(10, 0)),
            ask_size: Some(Decimal::new(10, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(1),
            recovery_applied: false,
            ts_event_ms: 30 * 60 * 1_000,
            ts_ingest_ms: 30 * 60 * 1_000 + 10,
        };
        let no = MarketEvent {
            event_id: "no-hi-1".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "no-token".to_string(),
            outcome_id: Some("no".to_string()),
            best_bid: Some(Decimal::new(14, 3)),
            best_ask: Some(Decimal::new(15, 3)),
            last_trade: None,
            bid_size: Some(Decimal::new(10, 0)),
            ask_size: Some(Decimal::new(10, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(2),
            recovery_applied: false,
            ts_event_ms: 30 * 60 * 1_000 + 100,
            ts_ingest_ms: 30 * 60 * 1_000 + 110,
        };

        let _ = strategy
            .on_market_event(
                &yes,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("first leg should succeed");
        let out = strategy
            .on_market_event(
                &no,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("second leg should succeed");
        assert!(
            out.is_empty(),
            "dominant probability >= 0.98 should not enter"
        );
    }

    #[test]
    fn closeout_prob_strategy_emits_early_exit_and_no_reentry_on_same_market() {
        let mut end_ts_map = std::collections::HashMap::new();
        end_ts_map.insert("yes-token".to_string(), 2 * 60 * 60 * 1_000);
        end_ts_map.insert("no-token".to_string(), 2 * 60 * 60 * 1_000);
        let mut strategy = CloseoutProbStrategy::new(
            "closeout_prob_v1",
            0,
            &["yes-token".to_string(), "no-token".to_string()],
            &end_ts_map,
        )
        .expect("strategy should build");

        let yes_entry = MarketEvent {
            event_id: "yes-entry".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "yes-token".to_string(),
            outcome_id: Some("yes".to_string()),
            best_bid: Some(Decimal::new(81, 2)),
            best_ask: Some(Decimal::new(82, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(20, 0)),
            ask_size: Some(Decimal::new(20, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(1),
            recovery_applied: false,
            ts_event_ms: 30 * 60 * 1_000,
            ts_ingest_ms: 30 * 60 * 1_000 + 10,
        };
        let no_entry = MarketEvent {
            event_id: "no-entry".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "no-token".to_string(),
            outcome_id: Some("no".to_string()),
            best_bid: Some(Decimal::new(17, 2)),
            best_ask: Some(Decimal::new(18, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(20, 0)),
            ask_size: Some(Decimal::new(20, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(2),
            recovery_applied: false,
            ts_event_ms: 30 * 60 * 1_000 + 100,
            ts_ingest_ms: 30 * 60 * 1_000 + 110,
        };
        let no_exit = MarketEvent {
            event_id: "no-exit".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "no-token".to_string(),
            outcome_id: Some("no".to_string()),
            best_bid: Some(Decimal::new(3, 3)),
            best_ask: Some(Decimal::new(7, 3)),
            last_trade: None,
            bid_size: Some(Decimal::new(20, 0)),
            ask_size: Some(Decimal::new(20, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(3),
            recovery_applied: false,
            ts_event_ms: 30 * 60 * 1_000 + 200,
            ts_ingest_ms: 30 * 60 * 1_000 + 210,
        };
        let yes_reentry = MarketEvent {
            event_id: "yes-reentry".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "yes-token".to_string(),
            outcome_id: Some("yes".to_string()),
            best_bid: Some(Decimal::new(87, 2)),
            best_ask: Some(Decimal::new(88, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(20, 0)),
            ask_size: Some(Decimal::new(20, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(4),
            recovery_applied: false,
            ts_event_ms: 30 * 60 * 1_000 + 300,
            ts_ingest_ms: 30 * 60 * 1_000 + 310,
        };
        let no_reentry = MarketEvent {
            event_id: "no-reentry".to_string(),
            run_id: "run1".to_string(),
            source: DataSource::Ws,
            market_id: "no-token".to_string(),
            outcome_id: Some("no".to_string()),
            best_bid: Some(Decimal::new(11, 2)),
            best_ask: Some(Decimal::new(12, 2)),
            last_trade: None,
            bid_size: Some(Decimal::new(20, 0)),
            ask_size: Some(Decimal::new(20, 0)),
            book_bids: vec![],
            book_asks: vec![],
            source_seq: Some(5),
            recovery_applied: false,
            ts_event_ms: 30 * 60 * 1_000 + 320,
            ts_ingest_ms: 30 * 60 * 1_000 + 330,
        };

        let _ = strategy
            .on_market_event(
                &yes_entry,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("first leg should succeed");
        let entry = strategy
            .on_market_event(
                &no_entry,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("second leg should emit entry");
        assert_eq!(entry.len(), 1);
        assert_eq!(entry[0].market_id, "yes-token");
        assert_eq!(
            entry[0].typed_payload().signal.side,
            Some(OpportunitySide::Buy)
        );

        let exit = strategy
            .on_market_event(
                &no_exit,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("exit leg should emit early sell");
        assert_eq!(exit.len(), 1);
        assert_eq!(exit[0].market_id, "yes-token");
        assert_eq!(
            exit[0].typed_payload().signal.side,
            Some(OpportunitySide::Sell)
        );

        let _ = strategy
            .on_market_event(
                &yes_reentry,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("reentry warmup should succeed");
        let blocked_reentry = strategy
            .on_market_event(
                &no_reentry,
                &StrategyContext {
                    run_id: "run1".to_string(),
                },
            )
            .expect("reentry check should succeed");
        assert!(
            blocked_reentry.is_empty(),
            "same market should not re-enter after one completed trade"
        );
    }
}
