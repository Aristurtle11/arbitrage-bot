// @Input 依赖: [运行统计、数据完整性告警策略、tracing 日志能力]
// @Output 提供: [RuntimeHealth 状态机与心跳/降级判定逻辑]
// @Pos 【身份】 应用运行健康模块。
//      【权力】 管理 degraded mode 生命周期、完整性阈值告警与 heartbeat 统计窗口。
//      【约束】 仅处理运行时健康判定，不处理业务策略与执行逻辑。

use tracing::{error, info, warn};

use std::collections::VecDeque;

const HEARTBEAT_WINDOW_MS: i64 = 60_000;

#[derive(Debug, Clone, Copy)]
pub(crate) struct DataIntegrityAlertPolicy {
    pub(crate) error_rate: f64,
    pub(crate) min_samples: usize,
    pub(crate) consecutive_errors: usize,
    pub(crate) recover_healthy_heartbeats: usize,
}

#[derive(Default)]
pub(crate) struct RunStats {
    pub(crate) raw_messages: usize,
    pub(crate) market_events: usize,
    pub(crate) opportunities: usize,
    pub(crate) execution_events: usize,
    pub(crate) persisted_events: usize,
    pub(crate) risk_rejections: usize,
    pub(crate) data_integrity_errors: usize,
    pub(crate) data_integrity_schema_errors: usize,
    pub(crate) data_integrity_invariant_errors: usize,
    pub(crate) candidate_pool_updates: usize,
    pub(crate) candidate_pool_switches: usize,
}

pub(crate) struct RuntimeHealth {
    pub(crate) degraded: bool,
    pub(crate) degraded_healthy_heartbeat_streak: usize,
    last_heartbeat_ts_ms: i64,
    raw_message_times: VecDeque<i64>,
    market_event_times: VecDeque<i64>,
    data_integrity_error_times: VecDeque<i64>,
    consecutive_data_integrity_errors: usize,
    data_integrity_alert_policy: DataIntegrityAlertPolicy,
}

impl RuntimeHealth {
    pub(crate) fn new(now_ms: i64, data_integrity_alert_policy: DataIntegrityAlertPolicy) -> Self {
        Self {
            degraded: false,
            degraded_healthy_heartbeat_streak: 0,
            last_heartbeat_ts_ms: now_ms,
            raw_message_times: VecDeque::new(),
            market_event_times: VecDeque::new(),
            data_integrity_error_times: VecDeque::new(),
            consecutive_data_integrity_errors: 0,
            data_integrity_alert_policy,
        }
    }

    pub(crate) fn record_raw_message(&mut self, ts_ms: i64) {
        self.raw_message_times.push_back(ts_ms);
        self.prune_old(ts_ms);
    }

    pub(crate) fn record_market_event(&mut self, ts_ms: i64) {
        self.market_event_times.push_back(ts_ms);
        self.prune_old(ts_ms);
    }

    pub(crate) fn mark_data_integrity_success(&mut self) {
        self.consecutive_data_integrity_errors = 0;
    }

    pub(crate) fn mark_data_integrity_error(&mut self, run_id: &str, ts_ms: i64) {
        self.data_integrity_error_times.push_back(ts_ms);
        self.consecutive_data_integrity_errors += 1;
        self.prune_old(ts_ms);
        if self.degraded {
            self.degraded_healthy_heartbeat_streak = 0;
        }

        let raw_1m = self.raw_message_times.len();
        let errors_1m = self.data_integrity_error_times.len();
        let error_rate_1m = if raw_1m == 0 {
            0.0
        } else {
            errors_1m as f64 / raw_1m as f64
        };

        let alert_triggered = should_raise_data_integrity_alert(
            raw_1m,
            errors_1m,
            self.consecutive_data_integrity_errors,
            self.data_integrity_alert_policy,
        );
        if !alert_triggered {
            return;
        }

        error!(
            event_name = "data_integrity_alert_threshold_exceeded",
            run_id = %run_id,
            raw_messages_1m = raw_1m,
            data_integrity_errors_1m = errors_1m,
            data_integrity_error_rate_1m = error_rate_1m,
            consecutive_data_integrity_errors = self.consecutive_data_integrity_errors,
            threshold_error_rate = self.data_integrity_alert_policy.error_rate,
            threshold_min_samples = self.data_integrity_alert_policy.min_samples,
            threshold_consecutive_errors = self.data_integrity_alert_policy.consecutive_errors,
            "data_integrity_alert_threshold_exceeded"
        );

        if !self.degraded {
            self.degraded = true;
            self.degraded_healthy_heartbeat_streak = 0;
            warn!(
                event_name = "degraded_mode_entered",
                run_id = %run_id,
                reason = "data_integrity_alert_threshold_exceeded",
                "degraded_mode_entered"
            );
        }
    }

    fn update_degraded_recovery_on_heartbeat(&mut self, run_id: &str) {
        if !self.degraded {
            return;
        }

        if self.consecutive_data_integrity_errors == 0 {
            self.degraded_healthy_heartbeat_streak += 1;
        } else {
            self.degraded_healthy_heartbeat_streak = 0;
        }

        if self.degraded_healthy_heartbeat_streak
            < self.data_integrity_alert_policy.recover_healthy_heartbeats
        {
            return;
        }

        self.degraded = false;
        self.degraded_healthy_heartbeat_streak = 0;
        info!(
            event_name = "degraded_mode_exited",
            run_id = %run_id,
            recover_healthy_heartbeats = self.data_integrity_alert_policy.recover_healthy_heartbeats,
            "degraded_mode_exited"
        );
    }

    pub(crate) fn maybe_emit_heartbeat(
        &mut self,
        run_id: &str,
        stats: &RunStats,
        now_ms: i64,
        heartbeat_interval_ms: u64,
    ) {
        if now_ms - self.last_heartbeat_ts_ms < heartbeat_interval_ms as i64 {
            return;
        }

        self.emit_heartbeat(run_id, stats, now_ms);
    }

    pub(crate) fn emit_heartbeat(&mut self, run_id: &str, stats: &RunStats, now_ms: i64) {
        self.prune_old(now_ms);
        self.update_degraded_recovery_on_heartbeat(run_id);

        info!(
            event_name = "process_heartbeat",
            run_id = %run_id,
            raw_messages = stats.raw_messages,
            market_events = stats.market_events,
            opportunities = stats.opportunities,
            execution_events = stats.execution_events,
            risk_rejections = stats.risk_rejections,
            raw_messages_1m = self.raw_message_times.len(),
            market_events_1m = self.market_event_times.len(),
            data_integrity_errors_1m = self.data_integrity_error_times.len(),
            data_integrity_error_rate_1m = self.data_integrity_error_rate_1m(),
            consecutive_data_integrity_errors = self.consecutive_data_integrity_errors,
            degraded_mode = self.degraded,
            pipeline_backlog = 0usize,
            "process_heartbeat"
        );

        self.last_heartbeat_ts_ms = now_ms;
    }

    fn prune_old(&mut self, now_ms: i64) {
        while matches!(
            self.raw_message_times.front(),
            Some(ts_ms) if now_ms - *ts_ms > HEARTBEAT_WINDOW_MS
        ) {
            self.raw_message_times.pop_front();
        }

        while matches!(
            self.market_event_times.front(),
            Some(ts_ms) if now_ms - *ts_ms > HEARTBEAT_WINDOW_MS
        ) {
            self.market_event_times.pop_front();
        }

        while matches!(
            self.data_integrity_error_times.front(),
            Some(ts_ms) if now_ms - *ts_ms > HEARTBEAT_WINDOW_MS
        ) {
            self.data_integrity_error_times.pop_front();
        }
    }

    fn data_integrity_error_rate_1m(&self) -> f64 {
        if self.raw_message_times.is_empty() {
            return 0.0;
        }
        self.data_integrity_error_times.len() as f64 / self.raw_message_times.len() as f64
    }
}

pub(crate) fn should_raise_data_integrity_alert(
    raw_messages_1m: usize,
    data_integrity_errors_1m: usize,
    consecutive_data_integrity_errors: usize,
    policy: DataIntegrityAlertPolicy,
) -> bool {
    if consecutive_data_integrity_errors >= policy.consecutive_errors {
        return true;
    }
    if raw_messages_1m < policy.min_samples {
        return false;
    }
    if raw_messages_1m == 0 {
        return false;
    }

    let error_rate = data_integrity_errors_1m as f64 / raw_messages_1m as f64;
    error_rate >= policy.error_rate
}
