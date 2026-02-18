// @Input 依赖: [CloseoutTrackedPosition/ComplementTrackedPosition 状态模型、快照路径与 run_id]
// @Output 提供: [monitor 持仓快照持久化、重启恢复与 open-position 重建能力]
// @Pos 【身份】 orchestrator 子模块（monitor_state），封装 closeout/complement 的状态快照生命周期。
//      【权力】 负责持仓状态落盘、恢复校验、去重与 pending_exit 跨 run 复位。
//      【约束】 仅处理状态读写与恢复，不参与交易决策或执行编排。

use super::*;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct CloseoutPositionStateSnapshot {
    pub(super) run_id: String,
    pub(super) positions: Vec<CloseoutTrackedPosition>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct ComplementPositionStateSnapshot {
    pub(super) run_id: String,
    pub(super) positions: Vec<ComplementTrackedPosition>,
}

fn monitor_state_snapshot_path(output_path: &str, suffix: &str) -> PathBuf {
    PathBuf::from(format!("{output_path}.{suffix}"))
}

pub(super) fn closeout_state_snapshot_path(output_path: &str) -> PathBuf {
    monitor_state_snapshot_path(output_path, CLOSEOUT_POSITIONS_SNAPSHOT_SUFFIX)
}

pub(super) fn complement_state_snapshot_path(output_path: &str) -> PathBuf {
    monitor_state_snapshot_path(output_path, COMPLEMENT_POSITIONS_SNAPSHOT_SUFFIX)
}

fn closeout_positions_snapshot_items(
    positions: &HashMap<String, CloseoutTrackedPosition>,
) -> Vec<CloseoutTrackedPosition> {
    let mut items: Vec<CloseoutTrackedPosition> = positions.values().cloned().collect();
    items.sort_by(|lhs, rhs| lhs.market_id.cmp(&rhs.market_id));
    items
}

fn complement_positions_snapshot_items(
    positions: &HashMap<String, ComplementTrackedPosition>,
) -> Vec<ComplementTrackedPosition> {
    let mut items: Vec<ComplementTrackedPosition> = positions.values().cloned().collect();
    items.sort_by(|lhs, rhs| lhs.pair_key.cmp(&rhs.pair_key));
    items
}

async fn persist_monitor_state_snapshot<T: Serialize>(
    snapshot_path: &Path,
    snapshot: &T,
) -> Result<()> {
    if let Some(parent) = snapshot_path.parent() {
        if !parent.as_os_str().is_empty() {
            tokio::fs::create_dir_all(parent).await?;
        }
    }

    let payload = serde_json::to_vec(snapshot)?;
    let tmp_path = PathBuf::from(format!("{}.tmp", snapshot_path.display()));
    tokio::fs::write(&tmp_path, payload).await?;
    tokio::fs::rename(&tmp_path, snapshot_path).await?;
    Ok(())
}

pub(super) async fn persist_closeout_positions_state(
    snapshot_path: &Path,
    run_id: &str,
    positions: &HashMap<String, CloseoutTrackedPosition>,
) -> Result<()> {
    let snapshot = CloseoutPositionStateSnapshot {
        run_id: run_id.to_string(),
        positions: closeout_positions_snapshot_items(positions),
    };
    persist_monitor_state_snapshot(snapshot_path, &snapshot).await
}

pub(super) async fn persist_complement_positions_state(
    snapshot_path: &Path,
    run_id: &str,
    positions: &HashMap<String, ComplementTrackedPosition>,
) -> Result<()> {
    let snapshot = ComplementPositionStateSnapshot {
        run_id: run_id.to_string(),
        positions: complement_positions_snapshot_items(positions),
    };
    persist_monitor_state_snapshot(snapshot_path, &snapshot).await
}

fn is_valid_closeout_position(position: &CloseoutTrackedPosition) -> bool {
    !position.market_id.trim().is_empty()
        && !position.hedge_market_id.trim().is_empty()
        && !position.strategy_id.trim().is_empty()
        && position.entry_price > Decimal::ZERO
        && position.remaining_size > Decimal::ZERO
        && position.closeout_end_ts_ms > 0
}

fn is_valid_complement_position(position: &ComplementTrackedPosition) -> bool {
    !position.pair_key.trim().is_empty()
        && !position.strategy_id.trim().is_empty()
        && !position.leg_a_market_id.trim().is_empty()
        && !position.leg_b_market_id.trim().is_empty()
        && position.entry_cost > Decimal::ZERO
        && position.remaining_size > Decimal::ZERO
}

pub(super) fn rebuild_closeout_open_positions(
    tracked_positions: &HashMap<String, CloseoutTrackedPosition>,
) -> HashMap<String, Decimal> {
    tracked_positions
        .iter()
        .filter(|(_, position)| position.remaining_size > Decimal::ZERO)
        .map(|(market_id, position)| (market_id.clone(), position.remaining_size))
        .collect()
}

pub(super) fn rebuild_complement_open_positions(
    tracked_positions: &HashMap<String, ComplementTrackedPosition>,
) -> HashMap<String, Decimal> {
    tracked_positions
        .iter()
        .filter(|(_, position)| position.remaining_size > Decimal::ZERO)
        .map(|(pair_key, position)| (pair_key.clone(), position.remaining_size))
        .collect()
}

pub(super) async fn load_closeout_positions_state(
    run_id: &str,
    snapshot_path: &Path,
    phase: &str,
) -> HashMap<String, CloseoutTrackedPosition> {
    let payload = match tokio::fs::read(snapshot_path).await {
        Ok(payload) => payload,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            info!(
                event_name = "closeout_state_recovery_loaded",
                run_id = %run_id,
                phase,
                snapshot_path = %snapshot_path.display(),
                snapshot_found = false,
                loaded_records = 0usize,
                restored_positions = 0usize,
                skipped_invalid = 0usize,
                skipped_duplicate = 0usize,
                pending_reset = 0usize,
                "closeout_state_recovery_loaded"
            );
            return HashMap::new();
        }
        Err(err) => {
            warn!(
                event_name = "closeout_state_recovery_failed",
                run_id = %run_id,
                phase,
                snapshot_path = %snapshot_path.display(),
                error = %err,
                "closeout_state_recovery_failed"
            );
            return HashMap::new();
        }
    };

    let snapshot: CloseoutPositionStateSnapshot = match serde_json::from_slice(&payload) {
        Ok(snapshot) => snapshot,
        Err(err) => {
            warn!(
                event_name = "closeout_state_recovery_failed",
                run_id = %run_id,
                phase,
                snapshot_path = %snapshot_path.display(),
                error = %err,
                "closeout_state_recovery_failed"
            );
            return HashMap::new();
        }
    };
    let loaded_records = snapshot.positions.len();
    let snapshot_run_id = snapshot.run_id.trim().to_string();
    let reset_pending_exit = snapshot_run_id != run_id;
    let mut restored = HashMap::new();
    let mut skipped_invalid = 0usize;
    let mut skipped_duplicate = 0usize;
    let mut pending_reset = 0usize;
    for mut position in snapshot.positions {
        position.market_id = position.market_id.trim().to_string();
        position.hedge_market_id = position.hedge_market_id.trim().to_string();
        position.strategy_id = position.strategy_id.trim().to_string();
        if let Some(slug) = position.market_slug.as_mut() {
            *slug = slug.trim().to_string();
            if slug.is_empty() {
                position.market_slug = None;
            }
        }
        if reset_pending_exit && position.pending_exit {
            position.pending_exit = false;
            pending_reset = pending_reset.saturating_add(1);
        }

        if !is_valid_closeout_position(&position) {
            skipped_invalid = skipped_invalid.saturating_add(1);
            continue;
        }
        if restored.contains_key(&position.market_id) {
            skipped_duplicate = skipped_duplicate.saturating_add(1);
            continue;
        }
        restored.insert(position.market_id.clone(), position);
    }

    info!(
        event_name = "closeout_state_recovery_loaded",
        run_id = %run_id,
        phase,
        snapshot_path = %snapshot_path.display(),
        snapshot_found = true,
        snapshot_run_id = %snapshot_run_id,
        loaded_records,
        restored_positions = restored.len(),
        skipped_invalid,
        skipped_duplicate,
        pending_reset,
        "closeout_state_recovery_loaded"
    );

    restored
}

pub(super) async fn load_complement_positions_state(
    run_id: &str,
    snapshot_path: &Path,
    phase: &str,
) -> HashMap<String, ComplementTrackedPosition> {
    let payload = match tokio::fs::read(snapshot_path).await {
        Ok(payload) => payload,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            info!(
                event_name = "complement_state_recovery_loaded",
                run_id = %run_id,
                phase,
                snapshot_path = %snapshot_path.display(),
                snapshot_found = false,
                loaded_records = 0usize,
                restored_positions = 0usize,
                skipped_invalid = 0usize,
                skipped_duplicate = 0usize,
                pending_reset = 0usize,
                "complement_state_recovery_loaded"
            );
            return HashMap::new();
        }
        Err(err) => {
            warn!(
                event_name = "complement_state_recovery_failed",
                run_id = %run_id,
                phase,
                snapshot_path = %snapshot_path.display(),
                error = %err,
                "complement_state_recovery_failed"
            );
            return HashMap::new();
        }
    };

    let snapshot: ComplementPositionStateSnapshot = match serde_json::from_slice(&payload) {
        Ok(snapshot) => snapshot,
        Err(err) => {
            warn!(
                event_name = "complement_state_recovery_failed",
                run_id = %run_id,
                phase,
                snapshot_path = %snapshot_path.display(),
                error = %err,
                "complement_state_recovery_failed"
            );
            return HashMap::new();
        }
    };
    let loaded_records = snapshot.positions.len();
    let snapshot_run_id = snapshot.run_id.trim().to_string();
    let reset_pending_exit = snapshot_run_id != run_id;
    let mut restored = HashMap::new();
    let mut skipped_invalid = 0usize;
    let mut skipped_duplicate = 0usize;
    let mut pending_reset = 0usize;
    for mut position in snapshot.positions {
        position.strategy_id = position.strategy_id.trim().to_string();
        position.leg_a_market_id = position.leg_a_market_id.trim().to_string();
        position.leg_b_market_id = position.leg_b_market_id.trim().to_string();
        if let Some(slug) = position.market_slug.as_mut() {
            *slug = slug.trim().to_string();
            if slug.is_empty() {
                position.market_slug = None;
            }
        }
        if let Some(canonical_pair_key) =
            super::complement_pair_key(&position.leg_a_market_id, &position.leg_b_market_id)
        {
            position.pair_key = canonical_pair_key;
        } else {
            skipped_invalid = skipped_invalid.saturating_add(1);
            continue;
        }
        if let Some(end_ts_ms) = position.pair_end_ts_ms {
            if end_ts_ms <= 0 {
                position.pair_end_ts_ms = None;
            }
        }
        if reset_pending_exit && position.pending_exit {
            position.pending_exit = false;
            pending_reset = pending_reset.saturating_add(1);
        }

        if !is_valid_complement_position(&position) {
            skipped_invalid = skipped_invalid.saturating_add(1);
            continue;
        }
        if restored.contains_key(&position.pair_key) {
            skipped_duplicate = skipped_duplicate.saturating_add(1);
            continue;
        }
        restored.insert(position.pair_key.clone(), position);
    }

    info!(
        event_name = "complement_state_recovery_loaded",
        run_id = %run_id,
        phase,
        snapshot_path = %snapshot_path.display(),
        snapshot_found = true,
        snapshot_run_id = %snapshot_run_id,
        loaded_records,
        restored_positions = restored.len(),
        skipped_invalid,
        skipped_duplicate,
        pending_reset,
        "complement_state_recovery_loaded"
    );

    restored
}
