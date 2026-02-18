// @Input 依赖: [OpportunityEvent typed payload、ExecutionEvent 时间线、monitor command channel]
// @Output 提供: [closeout/complement pending-order 解析、成交汇总、仓位同步与修复计划]
// @Pos 【身份】 orchestrator 子模块（monitor_sync），封装 monitor 与 execution 的同步语义。
//      【权力】 生成/更新 open-position 状态，触发 monitor 命令与 complement repair plan。
//      【约束】 不直接持有运行主循环，仅返回同步结果供 orchestrator 编排调用。

use super::*;

fn is_complement_strategy_id(strategy_id: &str) -> bool {
    matches!(
        strategy_id.trim(),
        "complement_arb_v1" | "complement_arb_mid_v1" | "complement_arb_5m_v1"
    )
}

pub(super) fn parse_complement_pending_order(
    opp: &domain::OpportunityEvent,
    payload: &OpportunityPayload,
    fallback_order_size: Decimal,
) -> Option<ComplementPendingOrder> {
    if !is_complement_strategy_id(&opp.strategy_id) {
        return None;
    }

    if !payload.signal.bundle_legs_present || payload.signal.bundle_legs_invalid_type {
        return None;
    }
    if payload.signal.bundle_legs.len() < 2 {
        return None;
    }

    let mut unique_market_ids = Vec::new();
    let mut leg_entry_prices: HashMap<String, Decimal> = HashMap::new();
    let mut leg_sizes: Vec<Decimal> = Vec::new();
    let mut side: Option<ComplementOrderSide> = None;
    for leg in &payload.signal.bundle_legs {
        let market_id = leg
            .market_id
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())?
            .to_string();
        if unique_market_ids
            .iter()
            .all(|value: &String| value != &market_id)
        {
            unique_market_ids.push(market_id.clone());
        }

        let leg_side = leg
            .side
            .map(|value| value.as_str())
            .and_then(ComplementOrderSide::parse)?;
        match side {
            Some(existing) if existing != leg_side => return None,
            Some(_) => {}
            None => side = Some(leg_side),
        }

        if let Some(entry_price) = leg.entry_price.filter(|value| *value > Decimal::ZERO) {
            leg_entry_prices.insert(market_id.clone(), entry_price);
        }
        if let Some(suggested_size) = leg.suggested_size.filter(|value| *value > Decimal::ZERO) {
            leg_sizes.push(suggested_size);
        }
    }

    if unique_market_ids.len() < 2 {
        return None;
    }

    let leg_a_market_id = unique_market_ids[0].clone();
    let leg_b_market_id = unique_market_ids[1].clone();
    let pair_key = super::complement_pair_key(&leg_a_market_id, &leg_b_market_id)?;
    let side = side?;

    let leg_a_entry_price = leg_entry_prices
        .get(&leg_a_market_id)
        .copied()
        .filter(|value| *value > Decimal::ZERO)?;
    let leg_b_entry_price = leg_entry_prices
        .get(&leg_b_market_id)
        .copied()
        .filter(|value| *value > Decimal::ZERO)?;

    let order_size = leg_sizes
        .into_iter()
        .fold(fallback_order_size, |acc, size| acc.min(size))
        .min(fallback_order_size);
    if order_size <= Decimal::ZERO {
        return None;
    }

    let pair_end_ts_ms = payload.pair.end_ts_ms.or_else(|| {
        let leg_a_end = payload
            .runtime
            .active_market_end_ts_ms
            .get(leg_a_market_id.as_str())
            .copied();
        let leg_b_end = payload
            .runtime
            .active_market_end_ts_ms
            .get(leg_b_market_id.as_str())
            .copied();
        match (leg_a_end, leg_b_end) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    });

    Some(ComplementPendingOrder {
        pair_key,
        strategy_id: opp.strategy_id.clone(),
        market_slug: extract_market_slug_from_payload(payload),
        side,
        leg_a_market_id,
        leg_b_market_id,
        leg_a_entry_price,
        leg_b_entry_price,
        order_size,
        pair_end_ts_ms,
    })
}

pub(super) fn parse_closeout_pending_order(
    opp: &domain::OpportunityEvent,
    payload: &OpportunityPayload,
    fallback_order_size: Decimal,
) -> Option<CloseoutPendingOrder> {
    if opp.strategy_id.trim() != "closeout_prob_v1" {
        return None;
    }

    if payload.signal.bundle_legs_present {
        return None;
    }

    let side = payload
        .signal
        .side
        .map(|side| match side {
            OpportunitySide::Buy => "buy",
            OpportunitySide::Sell => "sell",
        })
        .and_then(CloseoutOrderSide::parse)
        .unwrap_or(CloseoutOrderSide::Buy);
    let entry_price = payload
        .signal
        .entry_price
        .filter(|value| *value > Decimal::ZERO)?;
    let order_size = payload
        .signal
        .suggested_size
        .filter(|value| *value > Decimal::ZERO)
        .map(|value| value.min(fallback_order_size))
        .unwrap_or(fallback_order_size);
    if order_size <= Decimal::ZERO {
        return None;
    }

    let hedge_market_id = payload.pair.hedge_market_id.clone()?;
    let closeout_end_ts_ms = payload.pair.end_ts_ms.filter(|value| *value > 0)?;

    Some(CloseoutPendingOrder {
        market_id: opp.market_id.clone(),
        hedge_market_id,
        strategy_id: opp.strategy_id.clone(),
        market_slug: extract_market_slug_from_payload(payload),
        side,
        entry_price,
        order_size,
        closeout_end_ts_ms,
    })
}

#[derive(Debug, Default)]
pub(super) struct CloseoutOrderExecutionSummary {
    pub(super) filled_size: Decimal,
    pub(super) avg_fill_price: Option<Decimal>,
    pub(super) terminal_status: Option<domain::ExecutionStatus>,
    pub(super) terminal_error_code: Option<String>,
}

pub(super) fn summarize_closeout_order_execution(
    executions: &[domain::ExecutionEvent],
    order_id: &str,
) -> CloseoutOrderExecutionSummary {
    let mut summary = CloseoutOrderExecutionSummary::default();
    let mut terminal_ts_ms: Option<i64> = None;

    for exec in executions.iter().filter(|exec| exec.order_id == order_id) {
        if exec.filled_size > summary.filled_size {
            summary.filled_size = exec.filled_size;
            summary.avg_fill_price = exec.avg_fill_price;
        } else if exec.filled_size == summary.filled_size
            && summary.avg_fill_price.is_none()
            && exec.avg_fill_price.is_some()
        {
            summary.avg_fill_price = exec.avg_fill_price;
        }

        if matches!(
            exec.status,
            domain::ExecutionStatus::Filled
                | domain::ExecutionStatus::Cancelled
                | domain::ExecutionStatus::Rejected
                | domain::ExecutionStatus::Expired
        ) {
            let should_replace = terminal_ts_ms
                .map(|value| exec.ts_execution_ms >= value)
                .unwrap_or(true);
            if should_replace {
                terminal_ts_ms = Some(exec.ts_execution_ms);
                summary.terminal_status = Some(exec.status.clone());
                summary.terminal_error_code = exec.error_code.clone();
            }
        }
    }

    summary
}

fn summarize_complement_leg_execution(
    executions: &[domain::ExecutionEvent],
    opportunity_id: &str,
    market_id: &str,
) -> CloseoutOrderExecutionSummary {
    let mut summary = CloseoutOrderExecutionSummary::default();
    let mut terminal_ts_ms: Option<i64> = None;
    let bundle_order_prefix = format!("order-{opportunity_id}:leg-");
    let bundle_order_suffix = format!(":{market_id}");
    let single_order_id = format!("order-{opportunity_id}");

    for exec in executions {
        let bundle_match = exec.order_id.starts_with(&bundle_order_prefix)
            && exec.order_id.ends_with(&bundle_order_suffix);
        let single_match = exec.order_id == single_order_id && exec.market_id == market_id;
        if !bundle_match && !single_match {
            continue;
        }

        if exec.filled_size > summary.filled_size {
            summary.filled_size = exec.filled_size;
            summary.avg_fill_price = exec.avg_fill_price;
        } else if exec.filled_size == summary.filled_size
            && summary.avg_fill_price.is_none()
            && exec.avg_fill_price.is_some()
        {
            summary.avg_fill_price = exec.avg_fill_price;
        }

        if matches!(
            exec.status,
            domain::ExecutionStatus::Filled
                | domain::ExecutionStatus::Cancelled
                | domain::ExecutionStatus::Rejected
                | domain::ExecutionStatus::Expired
        ) {
            let should_replace = terminal_ts_ms
                .map(|value| exec.ts_execution_ms >= value)
                .unwrap_or(true);
            if should_replace {
                terminal_ts_ms = Some(exec.ts_execution_ms);
                summary.terminal_status = Some(exec.status.clone());
                summary.terminal_error_code = exec.error_code.clone();
            }
        }
    }

    summary
}

fn build_complement_repair_plan(
    pending: &ComplementPendingOrder,
    source_opportunity_id: &str,
    leg_a_summary: &CloseoutOrderExecutionSummary,
    leg_b_summary: &CloseoutOrderExecutionSummary,
) -> Option<ComplementRepairPlan> {
    let filled_a = leg_a_summary.filled_size;
    let filled_b = leg_b_summary.filled_size;
    let delta = (filled_a - filled_b).abs();
    if delta <= Decimal::ZERO {
        return None;
    }

    let (exposed_market_id, reference_price, trigger) = match pending.side {
        ComplementOrderSide::Buy => {
            if filled_a >= filled_b {
                (
                    pending.leg_a_market_id.clone(),
                    leg_a_summary
                        .avg_fill_price
                        .unwrap_or(pending.leg_a_entry_price),
                    ComplementRepairTrigger::UnbalancedBuyFill,
                )
            } else {
                (
                    pending.leg_b_market_id.clone(),
                    leg_b_summary
                        .avg_fill_price
                        .unwrap_or(pending.leg_b_entry_price),
                    ComplementRepairTrigger::UnbalancedBuyFill,
                )
            }
        }
        ComplementOrderSide::Sell => {
            if filled_a <= filled_b {
                (
                    pending.leg_a_market_id.clone(),
                    leg_a_summary
                        .avg_fill_price
                        .unwrap_or(pending.leg_a_entry_price),
                    ComplementRepairTrigger::UnbalancedSellFill,
                )
            } else {
                (
                    pending.leg_b_market_id.clone(),
                    leg_b_summary
                        .avg_fill_price
                        .unwrap_or(pending.leg_b_entry_price),
                    ComplementRepairTrigger::UnbalancedSellFill,
                )
            }
        }
    };

    if reference_price <= Decimal::ZERO {
        return None;
    }

    Some(ComplementRepairPlan {
        pair_key: pending.pair_key.clone(),
        strategy_id: pending.strategy_id.clone(),
        market_slug: pending.market_slug.clone(),
        source_opportunity_id: source_opportunity_id.to_string(),
        exposed_market_id,
        exposed_size: delta,
        reference_price,
        trigger,
    })
}

pub(super) async fn send_closeout_monitor_command(
    run_id: &str,
    command_tx: Option<&mpsc::Sender<CloseoutMonitorCommand>>,
    command: CloseoutMonitorCommand,
) {
    let Some(tx) = command_tx else {
        return;
    };

    if let Err(err) = tx.send(command).await {
        warn!(
            event_name = "closeout_monitor_command_send_failed",
            run_id = %run_id,
            error = %err,
            "closeout_monitor_command_send_failed"
        );
    }
}

pub(super) async fn send_complement_monitor_command(
    run_id: &str,
    command_tx: Option<&mpsc::Sender<ComplementMonitorCommand>>,
    command: ComplementMonitorCommand,
) {
    let Some(tx) = command_tx else {
        return;
    };

    if let Err(err) = tx.send(command).await {
        warn!(
            event_name = "complement_monitor_command_send_failed",
            run_id = %run_id,
            error = %err,
            "complement_monitor_command_send_failed"
        );
    }
}

fn upsert_complement_open_position(
    open_positions: &mut HashMap<String, Decimal>,
    pair_key: &str,
    filled_size: Decimal,
) {
    if filled_size <= Decimal::ZERO {
        return;
    }
    let entry = open_positions
        .entry(pair_key.to_string())
        .or_insert(Decimal::ZERO);
    *entry += filled_size;
}

fn reduce_complement_open_position(
    open_positions: &mut HashMap<String, Decimal>,
    pair_key: &str,
    filled_size: Decimal,
) {
    if filled_size <= Decimal::ZERO {
        return;
    }
    let Some(entry) = open_positions.get_mut(pair_key) else {
        return;
    };
    *entry = (*entry - filled_size).max(Decimal::ZERO);
    if *entry <= Decimal::ZERO {
        open_positions.remove(pair_key);
    }
}

pub(super) async fn sync_complement_monitor_with_executions(
    run_id: &str,
    executions: &[domain::ExecutionEvent],
    opportunity_id: &str,
    pending: &ComplementPendingOrder,
    open_positions: &mut HashMap<String, Decimal>,
    monitor_command_tx: Option<&mpsc::Sender<ComplementMonitorCommand>>,
) -> Vec<ComplementRepairPlan> {
    let leg_a_summary =
        summarize_complement_leg_execution(executions, opportunity_id, &pending.leg_a_market_id);
    let leg_b_summary =
        summarize_complement_leg_execution(executions, opportunity_id, &pending.leg_b_market_id);
    let paired_filled_size = leg_a_summary
        .filled_size
        .min(leg_b_summary.filled_size)
        .min(pending.order_size);
    let repair_plan =
        build_complement_repair_plan(pending, opportunity_id, &leg_a_summary, &leg_b_summary);
    let mut repair_plans = Vec::new();

    match pending.side {
        ComplementOrderSide::Buy => {
            if let Some(plan) = repair_plan.clone() {
                warn!(
                    event_name = "complement_monitor_unbalanced_buy_fill",
                    run_id = %run_id,
                    pair_key = %pending.pair_key,
                    leg_a_market_id = %pending.leg_a_market_id,
                    leg_b_market_id = %pending.leg_b_market_id,
                    leg_a_filled_size = %leg_a_summary.filled_size,
                    leg_b_filled_size = %leg_b_summary.filled_size,
                    paired_filled_size = %paired_filled_size,
                    repair_reason_code = plan.trigger.reason_code(),
                    "complement_monitor_unbalanced_buy_fill"
                );
                repair_plans.push(plan);
            }

            if paired_filled_size <= Decimal::ZERO {
                return repair_plans;
            }

            let leg_a_entry_price = leg_a_summary
                .avg_fill_price
                .unwrap_or(pending.leg_a_entry_price);
            let leg_b_entry_price = leg_b_summary
                .avg_fill_price
                .unwrap_or(pending.leg_b_entry_price);
            let entry_cost = leg_a_entry_price + leg_b_entry_price;
            if entry_cost <= Decimal::ZERO {
                return repair_plans;
            }

            upsert_complement_open_position(open_positions, &pending.pair_key, paired_filled_size);
            send_complement_monitor_command(
                run_id,
                monitor_command_tx,
                ComplementMonitorCommand::RegisterBuyFill {
                    pair_key: pending.pair_key.clone(),
                    strategy_id: pending.strategy_id.clone(),
                    market_slug: pending.market_slug.clone(),
                    leg_a_market_id: pending.leg_a_market_id.clone(),
                    leg_b_market_id: pending.leg_b_market_id.clone(),
                    entry_cost,
                    filled_size: paired_filled_size,
                    opened_ts_ms: domain::now_ms(),
                    pair_end_ts_ms: pending.pair_end_ts_ms,
                },
            )
            .await;
        }
        ComplementOrderSide::Sell => {
            if let Some(plan) = repair_plan.clone() {
                warn!(
                    event_name = "complement_monitor_unbalanced_sell_fill",
                    run_id = %run_id,
                    pair_key = %pending.pair_key,
                    leg_a_market_id = %pending.leg_a_market_id,
                    leg_b_market_id = %pending.leg_b_market_id,
                    leg_a_filled_size = %leg_a_summary.filled_size,
                    leg_b_filled_size = %leg_b_summary.filled_size,
                    paired_filled_size = %paired_filled_size,
                    repair_reason_code = plan.trigger.reason_code(),
                    "complement_monitor_unbalanced_sell_fill"
                );
                repair_plans.push(plan);
            }

            if paired_filled_size > Decimal::ZERO {
                reduce_complement_open_position(
                    open_positions,
                    &pending.pair_key,
                    paired_filled_size,
                );
                send_complement_monitor_command(
                    run_id,
                    monitor_command_tx,
                    ComplementMonitorCommand::ApplySellFill {
                        pair_key: pending.pair_key.clone(),
                        filled_size: paired_filled_size,
                    },
                )
                .await;
                return repair_plans;
            }

            let has_terminal_unfilled = matches!(
                leg_a_summary.terminal_status,
                Some(
                    domain::ExecutionStatus::Cancelled
                        | domain::ExecutionStatus::Expired
                        | domain::ExecutionStatus::Rejected
                )
            ) || matches!(
                leg_b_summary.terminal_status,
                Some(
                    domain::ExecutionStatus::Cancelled
                        | domain::ExecutionStatus::Expired
                        | domain::ExecutionStatus::Rejected
                )
            );
            if has_terminal_unfilled {
                send_complement_monitor_command(
                    run_id,
                    monitor_command_tx,
                    ComplementMonitorCommand::MarkSellUnfilled {
                        pair_key: pending.pair_key.clone(),
                    },
                )
                .await;
            }
        }
    }

    repair_plans
}

fn upsert_closeout_open_position(
    open_positions: &mut HashMap<String, Decimal>,
    market_id: &str,
    filled_size: Decimal,
) {
    if filled_size <= Decimal::ZERO {
        return;
    }
    let entry = open_positions
        .entry(market_id.to_string())
        .or_insert(Decimal::ZERO);
    *entry += filled_size;
}

fn reduce_closeout_open_position(
    open_positions: &mut HashMap<String, Decimal>,
    market_id: &str,
    filled_size: Decimal,
) {
    if filled_size <= Decimal::ZERO {
        return;
    }
    let Some(entry) = open_positions.get_mut(market_id) else {
        return;
    };
    *entry = (*entry - filled_size).max(Decimal::ZERO);
    if *entry <= Decimal::ZERO {
        open_positions.remove(market_id);
    }
}

pub(super) async fn sync_closeout_monitor_with_executions(
    run_id: &str,
    executions: &[domain::ExecutionEvent],
    pending_orders: &mut HashMap<String, CloseoutPendingOrder>,
    open_positions: &mut HashMap<String, Decimal>,
    monitor_command_tx: Option<&mpsc::Sender<CloseoutMonitorCommand>>,
) {
    let mut order_ids = HashSet::new();
    for exec in executions {
        order_ids.insert(exec.order_id.clone());
    }

    for order_id in order_ids {
        let Some(pending) = pending_orders.remove(&order_id) else {
            continue;
        };
        let summary = summarize_closeout_order_execution(executions, &order_id);
        let is_terminal = summary.terminal_status.is_some();
        if !is_terminal && summary.filled_size <= Decimal::ZERO {
            pending_orders.insert(order_id, pending);
            continue;
        }

        match pending.side {
            CloseoutOrderSide::Buy => {
                if summary.filled_size <= Decimal::ZERO {
                    continue;
                }
                let filled = summary.filled_size.min(pending.order_size);
                let entry_price = summary.avg_fill_price.unwrap_or(pending.entry_price);
                upsert_closeout_open_position(open_positions, &pending.market_id, filled);
                send_closeout_monitor_command(
                    run_id,
                    monitor_command_tx,
                    CloseoutMonitorCommand::RegisterBuyFill {
                        market_id: pending.market_id,
                        hedge_market_id: pending.hedge_market_id,
                        strategy_id: pending.strategy_id,
                        market_slug: pending.market_slug,
                        entry_price,
                        filled_size: filled,
                        opened_ts_ms: domain::now_ms(),
                        closeout_end_ts_ms: pending.closeout_end_ts_ms,
                    },
                )
                .await;
            }
            CloseoutOrderSide::Sell => {
                if summary.filled_size > Decimal::ZERO {
                    let filled = summary.filled_size.min(pending.order_size);
                    reduce_closeout_open_position(open_positions, &pending.market_id, filled);
                    send_closeout_monitor_command(
                        run_id,
                        monitor_command_tx,
                        CloseoutMonitorCommand::ApplySellFill {
                            market_id: pending.market_id,
                            filled_size: filled,
                        },
                    )
                    .await;
                    continue;
                }

                if matches!(
                    summary.terminal_status,
                    Some(
                        domain::ExecutionStatus::Cancelled
                            | domain::ExecutionStatus::Expired
                            | domain::ExecutionStatus::Rejected
                    )
                ) {
                    send_closeout_monitor_command(
                        run_id,
                        monitor_command_tx,
                        CloseoutMonitorCommand::MarkSellUnfilled {
                            market_id: pending.market_id,
                        },
                    )
                    .await;
                }
            }
        }
    }
}
