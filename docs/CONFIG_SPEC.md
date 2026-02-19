# CONFIG_SPEC

## Meta
- version: 0.2
- status: draft
- owner: dzc
- updated_at: 2026-02-18
- source_of_truth: `docs/PROJECT_CHARTER.md`

## 1. Goal
定义运行时配置结构与校验规则，防止配置散落在代码中。  
MVP 阶段优先支持 `TOML + ENV override`。

## 2. Config Precedence
- P1: `ENV` (highest)
- P2: runtime config file (e.g. `config/local.toml`)
- P3: default config file (e.g. `config/default.toml`)
- P4: hardcoded defaults (lowest, SHOULD 最少使用)

## 2.1 Requiredness Rule
- R1: 配置加载 MUST 按 precedence 查找，直到命中值。
- R2: 仅当某项在 P1-P4 全部缺失时，才判定为缺失错误并启动失败。
- R3: `runtime.mode` 缺省值固定为 `paper`（MVP），即使未设置 ENV 也可启动。
- R4: 生产环境（CI/Prod）SHOULD 显式提供连接类配置，避免依赖硬编码默认。

## 3. MVP Schema
```toml
[runtime]
mode = "paper"                    # MUST be "paper" in MVP
run_mode = "low-latency"          # low-latency | debug-replay
run_id = "auto"
log_level = "info"
max_events = 20                   # >0: 有上限; -1: 无限运行

[market]
source = "mock"                   # mock | polymarket
select_mode = "manual"            # manual | auto
websocket_url = "wss://example/ws"
rest_base_url = "https://example/api"
subscribe_market_ids = ["market-1"]  # polymarket 时填 token ids
rest_snapshot_interval_ms = 15000
ws_reconnect_min_ms = 500
ws_reconnect_max_ms = 30000

[scan]
market_limit = 500
top_volume = 80                 # complement 模式按 volume 取前 N（含 complement_arb_v1/complement_arb_mid_v1/complement_arb_5m_v1）；closeout 模式扫描 2h 窗口全量集合
max_workers = 8
interval_ms = 20000
adaptive_max_interval_ms = 60000 # scanner 自适应降频上限（429/timeout/fetch failure 压力上升时拉长间隔）
min_edge_bps = -20
candidate_pool_size = 20
switch_min_improvement_bps = 2
request_timeout_ms = 3000
book_request_budget_rps = 40      # scanner/monitor/recovery 共享的 `/book` 请求预算（每秒令牌）
book_request_budget_burst = 40    # scanner/monitor/recovery 共享的 `/book` 请求突发桶容量
complement_exit_target_sum = "1.0" # complement 持仓退出阈值：sum(best_bid) >= threshold 时触发卖出
complement_exit_max_hold_ms = 3600000 # complement 持仓最长持有时长，超时触发去风险退出

[strategy]
enabled = ["book_edge_v1"]         # book_edge_v1 | complement_arb_v1 | complement_arb_mid_v1 | complement_arb_5m_v1 | closeout_prob_v1 | placeholder_v1(alias)
min_edge_bps = 5

[execution.paper]
order_size = "1.0"
fee_bps = 0
default_ttl_ms = 3000

[risk]
initial_capital = "50.0"
max_order_size = "1.0"
max_total_exposure = "50.0"
cooldown_ms = 0
market_reentry_lock_ms = 7200000
circuit_breaker_rejections = 5

[storage]
backend = "file"
path = "data/events.jsonl"

[observability]
emit_json_logs = true
heartbeat_interval_ms = 5000
data_integrity_alert_rate = 0.01
data_integrity_alert_min_samples = 20
data_integrity_alert_consecutive = 3
```

## 4. ENV Mapping
| ENV Key | Target | Required in ENV | Required in Final Config |
| --- | --- | --- | --- |
| `ARB_MARKET_SOURCE` | `market.source` | NO | YES (has default) |
| `ARB_RUNTIME_MODE` | `runtime.mode` | NO | YES (has default) |
| `ARB_RUN_MODE` | `runtime.run_mode` | NO | YES (has default) |
| `ARB_MARKET_WS_URL` | `market.websocket_url` | NO | YES |
| `ARB_MARKET_REST_URL` | `market.rest_base_url` | NO | YES |
| `ARB_MARKET_IDS` | `market.subscribe_market_ids` | NO | YES |
| `ARB_ORDER_SIZE` | `execution.paper.order_size` | NO | YES |
| `ARB_FEE_BPS` | `execution.paper.fee_bps` | NO | YES |
| `ARB_RISK_INITIAL_CAPITAL` | `risk.initial_capital` | NO | YES |
| `ARB_RISK_MAX_ORDER_SIZE` | `risk.max_order_size` | NO | YES |
| `ARB_RISK_MAX_TOTAL_EXPOSURE` | `risk.max_total_exposure` | NO | YES |
| `ARB_RISK_COOLDOWN_MS` | `risk.cooldown_ms` | NO | YES |
| `ARB_RISK_MARKET_REENTRY_LOCK_MS` | `risk.market_reentry_lock_ms` | NO | YES |
| `ARB_RISK_CIRCUIT_BREAKER_REJECTIONS` | `risk.circuit_breaker_rejections` | NO | YES |
| `ARB_STORAGE_PATH` | `storage.path` | NO | YES |

当前 `app` 运行时以 CLI 参数生效，关键映射如下：
- `--max-events` -> `runtime.max_events`
- `--market-select-mode` -> `market.select_mode`
- `--order-size` -> `execution.paper.order_size`
- `--risk-initial-capital` -> `risk.initial_capital`
- `--risk-max-order-size` -> `risk.max_order_size`
- `--risk-max-total-exposure` -> `risk.max_total_exposure`
- `--risk-cooldown-ms` -> `risk.cooldown_ms`
- `--risk-market-reentry-lock-ms` -> `risk.market_reentry_lock_ms`
- `--risk-circuit-breaker-rejections` -> `risk.circuit_breaker_rejections`
- `--data-integrity-alert-rate` -> `observability.data_integrity_alert_rate`
- `--data-integrity-alert-min-samples` -> `observability.data_integrity_alert_min_samples`
- `--data-integrity-alert-consecutive` -> `observability.data_integrity_alert_consecutive`
- `--scan-market-limit` -> `scan.market_limit`
- `--scan-top-volume` -> `scan.top_volume`（仅 complement 模式生效；closeout 模式全量扫描 2h 窗口）
- `--scan-max-workers` -> `scan.max_workers`
- `--scan-interval-ms` -> `scan.interval_ms`
- `--scan-adaptive-max-interval-ms` -> `scan.adaptive_max_interval_ms`
- `--scan-min-edge-bps` -> `scan.min_edge_bps`
- `--scan-candidate-pool-size` -> `scan.candidate_pool_size`
- `--scan-switch-min-improvement-bps` -> `scan.switch_min_improvement_bps`
- `--scan-request-timeout-ms` -> `scan.request_timeout_ms`
- `--book-request-budget-rps` -> `scan.book_request_budget_rps`
- `--book-request-budget-burst` -> `scan.book_request_budget_burst`
- `--complement-exit-target-sum` -> `scan.complement_exit_target_sum`
- `--complement-exit-max-hold-ms` -> `scan.complement_exit_max_hold_ms`

短周期策略契约（`market.select_mode=auto` 且主策略为 `complement_arb_mid_v1`/`complement_arb_5m_v1`）：
- runtime MUST 强制应用 cadence baseline：`mid=600000ms`、`5m=120000ms`（覆盖用户传入 `--scan-interval-ms`）。
- runtime MUST 强制应用 scanner `/book` timeout：`mid=1000ms`、`5m=600ms`（覆盖用户传入 `--scan-request-timeout-ms`）。
- runtime MUST 派生 reconnect profile（connect/snapshot/reconnect/backoff/idle-timeout）：
  - `mid`: `2000/3000/6000ms`, backoff `200->...->1000ms`, idle-timeout `1200ms`
  - `5m`: `1200/1500/3000ms`, backoff `100->...->800ms`, idle-timeout `1200ms`

## 5. Validation Rules
- V1: `runtime.mode` 在 MVP MUST 等于 `paper`。
- V2: `runtime.run_mode` MUST 在 `low-latency|debug-replay` 中。
- V3: `market.subscribe_market_ids` MUST 非空。
- V4: `ws_reconnect_min_ms <= ws_reconnect_max_ms`。
- V5: `execution.paper.order_size > 0`。
- V6: `execution.paper.fee_bps >= 0`。
- V7: `storage.path` 父目录不存在时 SHOULD 自动创建。
- V8: Final config 生成后 MUST 输出一次有效配置摘要（脱敏）。
- V9: `market.source=polymarket` 时 `subscribe_market_ids` MUST 使用真实 token ids，禁止占位值。
- V10: `risk.max_order_size > 0`。
- V11: `risk.max_total_exposure > 0`。
- V12: `risk.cooldown_ms >= 0`。
- V13: `risk.circuit_breaker_rejections >= 1`。
- V14: `low-latency` 模式 SHOULD 仅持久化终态执行事件；`debug-replay` 模式 SHOULD 持久化全链路事件用于回放。
- V15: `observability.data_integrity_alert_rate` MUST 在 `(0, 1]`。
- V16: `observability.data_integrity_alert_min_samples > 0`。
- V17: `observability.data_integrity_alert_consecutive >= 1`。
- V18: 当 `strategy.enabled` 包含 `complement_arb_v1`/`complement_arb_mid_v1`/`complement_arb_5m_v1` 时，`market.subscribe_market_ids` MUST 至少包含 2 个市场 ID（成对市场）。
- V19: `market.select_mode` MUST 在 `manual|auto` 中。
- V20: `market.select_mode=auto` MUST 仅在 `market.source=polymarket` 下启用，且不接受手工 `subscribe_market_ids/market_slug` 输入。
- V21: `scan.market_limit/top_volume/max_workers/interval_ms/adaptive_max_interval_ms/candidate_pool_size/request_timeout_ms` MUST `> 0`。
- V22: `runtime.max_events` MUST 为 `-1`（无限运行）或正整数（有限运行）。
- V23: 当 `strategy.enabled` 包含 `closeout_prob_v1` 时，`market.source` MUST 为 `polymarket`。
- V24: 当 `strategy.enabled` 包含 `closeout_prob_v1` 且 `market.select_mode=manual` 时，`market.subscribe_market_ids` MUST 至少包含 2 个 token id（YES/NO 成对腿）。
- V25: 当 `strategy.enabled` 包含 `closeout_prob_v1` 时，运行前 MUST 可为每个 active token id 解析有效 `endDate`（UTC 时间戳）用于 `time_to_end<=2h` 约束。
- V26: 当 `market.select_mode=auto` 时，`strategy.enabled` MUST 包含且仅能包含一个自动选盘主策略：`complement_arb_v1`、`complement_arb_mid_v1`、`complement_arb_5m_v1` 或 `closeout_prob_v1`（不可同时启用多种 auto 主策略）。
- V29: 当 `market.select_mode=auto` 且策略为 `complement_arb_mid_v1` 或 `complement_arb_5m_v1` 时，候选扫描 MUST 仅覆盖 `endDate` 位于未来 1 小时窗口的可下单市场，并分别执行 recurrence 过滤（`mid: 15m|hourly`，`5m: 5m`）。
- V27: `risk.initial_capital > 0`。
- V28: `risk.market_reentry_lock_ms >= 0`。
- V30: `scan.complement_exit_target_sum` MUST 在 `(0, 2]`。
- V31: `scan.complement_exit_max_hold_ms > 0`。
- V32: `scan.book_request_budget_rps > 0`，并作为 scanner + monitor + recovery 共享预算上限。
- V33: `scan.book_request_budget_burst > 0`，用于控制共享预算突发容量。
- V34: `scan.adaptive_max_interval_ms >= scan.interval_ms`，避免自适应上限低于基础扫描周期。
- V35: 当 `market.select_mode=auto` 且主策略为 `complement_arb_mid_v1`/`complement_arb_5m_v1` 时，runtime MUST 执行短周期契约覆盖（baseline cadence + scanner timeout + reconnect/idle profile），以保证 `SCAN_CADENCE_POLICY` 一致性。

## 6. Secret Policy
- MVP SHOULD 不引入真实交易密钥。
- 若未来引入 API secrets，MUST 仅通过 ENV 或 secret manager 注入。
- 禁止在仓库提交明文 secret。

## 7. Post-MVP Extension Rules
- 新配置项 MUST 提供默认值或清晰迁移说明。
- 删除配置项 MUST 至少保留一个版本兼容读取并给出 deprecated log。
- 新增执行模式（如 `live`）MUST 通过 ADR 审批。
