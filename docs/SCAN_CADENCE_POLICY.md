# SCAN_CADENCE_POLICY

## Meta
- version: 0.1
- status: active
- owner: dzc
- updated_at: 2026-02-18
- source_of_truth: `docs/ARCHITECTURE.md`

## 1. Goal
固化短周期市场（`5m` / `15m` / `hourly`）的扫描节奏，统一“覆盖率优先 + 切盘时效优先”的执行口径。

## 2. Scope
- 仅适用于 `market.source=polymarket` 且 `market.select_mode=auto`。
- 仅约束短周期互补套利扫描：`complement_arb_mid_v1` 与 `complement_arb_5m_v1`。
- 不覆盖 `closeout_prob_v1` 的 2h closeout 选盘节奏。

## 3. Definitions
- `baseline scan`：低频、周期性全量重建候选池，用于兜底覆盖，防止候选池漂移。
- `boundary time (T)`：市场切盘边界时刻。
  - `5m`：每个 UTC 分钟 `%5==0` 且 `second=0`。
  - `15m`：每个 UTC 分钟 `%15==0` 且 `second=0`。
  - `hourly`：每个 UTC 整点（`minute=0, second=0`）。
- `boundary scan`：围绕 `T` 的短窗口高频扫描，用于捕捉“旧盘结束 / 新盘切换”瞬间。
- `disconnect detection latency`：从“连接已不可用/无有效数据”到系统进入 reconnect 路径的耗时。
- `recovery latency`：从进入 reconnect 到恢复首条可用市场事件（含必要 snapshot/recovery）的耗时。

## 4. Verification Snapshot (2026-02-18 UTC)
- Gamma 短周期窗口抽样显示：`5m/15m/hourly` 的 `endDate` 对齐各自边界，短周期样本对齐率为 `100%`。
- 同时，短周期市场并非“到点才创建”：`5m/15m` 通常提前约 `24h` 挂出，`hourly` 通常提前约 `49h` 挂出。
- 因此扫描策略 MUST 同时包含：
  - 低频基线（保证全局覆盖）
  - 边界高频（保证切盘时效）

## 5. Cadence Contract
### 5.1 `complement_arb_mid_v1`（`15m|hourly`）
- baseline scan：固定每 `10m` 一次（`scan_interval_ms=600000`）。
- boundary scan：对每个 `15m` 边界时刻 `T` 执行 5 次定点扫描：
  - `T-90s`
  - `T-45s`
  - `T-10s`
  - `T+5s`
  - `T+15s`

### 5.2 `complement_arb_5m_v1`（`5m`）
- baseline scan：固定每 `120s` 一次（`scan_interval_ms=120000`）。
- boundary scan：对每个 `5m` 边界时刻 `T` 执行同样 5 次定点扫描：
  - `T-90s`
  - `T-45s`
  - `T-10s`
  - `T+5s`
  - `T+15s`

### 5.3 Failure Fallback
- 若某个边界窗口内连续扫描失败（例如 `RATE_LIMIT_ERROR` / timeout），MUST 在 `T+30s` 追加一次补扫。
- 若候选池为空且当前 active pair 不可用，MUST 立即触发一次应急补扫（不等待下一次 baseline）。

## 6. Request Path Latency Budget（Scanner / Monitor / Snapshot-Recovery）
### 6.1 Scanner `/book`（估价）
- `complement_arb_5m_v1`:
  - single request timeout: `600ms`
  - retry budget: `1`（最多 `2` 次尝试）
  - scan cycle latency: 常规 `<=5s`；boundary window `<=2.5s`
- `complement_arb_mid_v1`（`15m|hourly`）:
  - single request timeout: `1000ms`
  - retry budget: `1-2`
  - scan cycle latency: `<=10s`

### 6.2 Monitor `/book`（持仓退出）
- `complement_arb_5m_v1`:
  - min refresh interval: `250-500ms`
  - trigger-to-detect latency: `<=1s`
  - detect-to-exit-signal latency: `<=1.5s`
- `complement_arb_mid_v1`（`15m|hourly`）:
  - min refresh interval: `500-1000ms`
  - trigger-to-detect latency: `<=2s`
  - detect-to-exit-signal latency: `<=3s`

### 6.3 Snapshot / Recovery（启动与断线恢复）
- `complement_arb_5m_v1`:
  - connect timeout per attempt: `1200ms`
  - snapshot phase timeout: `1500ms`
  - max reconnect/recovery elapsed: `3000ms`
- `complement_arb_mid_v1`（`15m|hourly`）:
  - connect timeout per attempt: `2000ms`
  - snapshot phase timeout: `3000ms`
  - max reconnect/recovery elapsed: `6000ms`

### 6.4 Qualification Baseline vs Industry Range (Public Internet)
- qualification baseline（本项目合格线）: MUST 满足 `6.1-6.3` 的分档预算。
- common public-bot range（参考）:
  - scanner `/book` timeout 常见 `500-1500ms`
  - monitor refresh 常见 `200ms-1s`
  - recovery total window 常见 `3-10s`
- 注：上述参考不等于 HFT 共址标准；本项目定位为公网短周期套利基线。

## 7. Disconnect and Recovery SLO
### 7.1 `complement_arb_5m_v1` Profile
- disconnect detection timeout（stale guard）: `1200ms`。
- reconnect backoff: `100ms -> 200ms -> 400ms -> 800ms`（cap `800ms`）。
- connect timeout per attempt: `1200ms`。
- snapshot phase timeout: `1500ms`。
- max reconnect/recovery elapsed: `3000ms`。
- stale-data no-new-entry guard: 数据陈旧超过 `1200ms` 时 MUST 停止新开仓，仅允许去风险退出。
- SLO target:
  - detection latency: `p95 < 600ms`, `p99 < 1000ms`
  - recovery latency: `p95 < 1.5s`, `p99 < 3s`

### 7.2 `complement_arb_mid_v1`（`15m|hourly`）Profile
- disconnect detection timeout（stale guard）: `1200ms`。
- reconnect backoff: `200ms -> 400ms -> 800ms -> 1000ms`（cap `1000ms`）。
- connect timeout per attempt: `2000ms`。
- snapshot phase timeout: `3000ms`。
- max reconnect/recovery elapsed: `6000ms`。
- stale-data no-new-entry guard: 数据陈旧超过 `2000ms` 时 MUST 停止新开仓，仅允许去风险退出。
- SLO target:
  - detection latency: `p95 < 700ms`, `p99 < 1200ms`
  - recovery latency: `p95 < 3s`, `p99 < 6s`

### 7.3 Control Principle
- 本策略不追求“绝不掉线”；MUST 追求“快速检测 + 快速恢复 + 断线期间停开仓”。
- 任意 run 若 `p99 recovery latency` 连续超目标，MUST 触发参数回归评审（backoff/timeout/budget）。

## 8. Runtime Topology Constraint
- 由于 `auto` 模式一次仅允许一个自动主策略，`complement_arb_mid_v1` 与 `complement_arb_5m_v1` MUST 分别运行在独立 app 实例中。
- 两实例的扫描预算（`/book` request budget）MUST 统一评估总量，避免并发叠加触发限流。

## 9. Current Implementation Status
- 当前 app 已内建短周期扫描调度器：`baseline + boundary 5-shot + T+30s failure fallback`。
- 当前 app 已在 short-cycle 策略启用分档 scanner 参数（baseline interval、`/book` timeout、retry budget）。
- 当前 app 已在 short-cycle 策略启用分档 reconnect profile（connect/snapshot timeout、max recovery elapsed、exponential backoff cap）。
- 当前 WS 读路径已接入 `stream idle-timeout` 探测，超过阈值会触发 reconnect + snapshot recovery 路径，避免静默卡住。

## 10. Observability Checklist
执行本策略时 SHOULD 持续观测：
- `scan_cadence_contract_applied`
- `candidate_scan_triggered`
- `candidate_scan_cycle_completed`
- `candidate_scan_pressure_changed`
- `candidate_pool_scan_failed`
- `rate_limit_ratio` / `retry_amplification` / `budget_denied`
- `ingestion_stream_idle_timeout`
- `ingestion_reconnect_failed`
- `ingestion_reconnect_succeeded`
- `ingestion_reconnect_timeout_exceeded`
- `recovery_snapshot_phase_timeout`

若边界窗口后候选池长期为空或切盘延迟升高，MUST 重新评估扫描预算与边界窗口参数。

## 11. Change Protocol
- 本策略变更 MUST 同步更新：
  - `docs/ARCHITECTURE.md`（流程语义）
  - `docs/CONFIG_SPEC.md`（参数语义，如新增边界调度配置）
  - `docs/INDEX.md`（目录索引）
