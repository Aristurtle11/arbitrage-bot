# RATE_LIMIT_LATENCY_PRIORITY_PLAN

## Meta
- version: 0.1
- status: done
- owner: dzc
- updated_at: 2026-02-18
- source_of_truth: `docs/BACKLOG.yaml`

## 1. Priority Declaration
- 本文档在执行期间曾作为**最高优先级执行清单**，用于收敛“接口限流风险 + 延迟放大风险”。
- `L-001` 到 `L-006` 已全部完成；后续调优 SHOULD 继续复用本文档指标口径与回归门禁。
- 若新增并行治理项，MUST 在 `docs/BACKLOG.yaml` 显式登记依赖关系。

## 2. Problem Statement
- 当前运行时对 Polymarket CLOB `/book` 与 Gamma markets 请求存在多入口并发（scanner + monitor + recovery）。
- 这些入口缺少统一请求预算与限流感知重试，可能触发 `429`，并在重试阶段进一步放大请求压力。
- 结果是：候选更新滞后、退出信号延迟、重连恢复变慢，最终削弱 paper trading 的验证效率与稳定性。

## 3. Main Issues
| ID | Type | Severity | Problem | Evidence | Backlog Item | Status |
| --- | --- | --- | --- | --- | --- | --- |
| `L-001` | Must | High | 缺少全局请求预算器，scanner/closeout monitor/complement monitor/recovery 各自发起 `/book` 请求，无法统一限流。 | `crates/app/src/orchestrator.rs:1560`; `crates/app/src/orchestrator.rs:1986`; `crates/app/src/orchestrator.rs:3545`; `crates/app/src/orchestrator.rs:4440`; `crates/adapters-market/src/lib.rs:984` | `AB-042` | done |
| `L-002` | Must | High | `/book` 与 Gamma 请求在 `429/5xx` 时采用短线性退避，且未消费 `Retry-After`，限流阶段可能“重试加压”。 | `crates/adapters-market/src/lib.rs:218`; `crates/adapters-market/src/lib.rs:442`; `crates/adapters-market/src/lib.rs:456`; `crates/app/src/orchestrator.rs:2928`; `crates/app/src/orchestrator.rs:3010`; `crates/app/src/orchestrator.rs:3023` | `AB-043` | done |
| `L-003` | Must | High | 两个 position monitor 每秒轮询且按仓位线性串行请求；仓位增长会同时放大请求量与退出信号延迟。 | `crates/app/src/orchestrator.rs:1615`; `crates/app/src/orchestrator.rs:1639`; `crates/app/src/orchestrator.rs:1691`; `crates/app/src/orchestrator.rs:1743`; `crates/app/src/orchestrator.rs:1764`; `crates/app/src/orchestrator.rs:2224`; `crates/app/src/orchestrator.rs:2267`; `crates/app/src/orchestrator.rs:2287` | `AB-044` | done |
| `L-004` | Must | High | auto scanner 默认并发和扫描范围偏激进，closeout/short-cycle 分页 + 大量种子会造成高频 `/book` 压力并拖慢候选更新。 | `crates/app/src/orchestrator.rs:64`; `crates/app/src/orchestrator.rs:65`; `crates/app/src/orchestrator.rs:66`; `crates/app/src/orchestrator.rs:67`; `crates/app/src/orchestrator.rs:76`; `crates/app/src/orchestrator.rs:77`; `crates/app/src/orchestrator.rs:78`; `crates/app/src/orchestrator.rs:4068`; `crates/app/src/orchestrator.rs:4163`; `crates/app/src/orchestrator.rs:4380`; `crates/app/src/orchestrator.rs:4653` | `AB-045` | done |
| `L-005` | Should | Medium | recovery snapshot 与候选切盘重连缺少更细粒度超时/并发预算，异常网络下会拉长恢复路径。 | `crates/adapters-market/src/lib.rs:285`; `crates/adapters-market/src/lib.rs:302`; `crates/adapters-market/src/lib.rs:1014`; `crates/adapters-market/src/lib.rs:1457`; `crates/adapters-market/src/lib.rs:1480`; `crates/adapters-market/src/lib.rs:1575`; `crates/app/src/orchestrator.rs:98`; `crates/app/src/orchestrator.rs:4560`; `crates/app/src/orchestrator.rs:5264`; `crates/app/src/orchestrator.rs:5752` | `AB-046` | done |
| `L-006` | Should | Medium | 缺少请求预算与限流健康度指标（429 比例、重试膨胀、预算占用、关键循环延迟），难以持续调优。 | `crates/app/src/orchestrator.rs:4370`; `crates/app/src/orchestrator.rs:2108`; `crates/app/src/orchestrator.rs:2785`; `crates/adapters-market/src/lib.rs:309` | `AB-047` | done |

## 4. Why It Matters (Quantified Pressure Baseline)
- Complement monitor 压力近似：`2 * complement_open_positions` req/s（每仓位每轮 2 次 `/book`）。
- Closeout monitor 压力近似：`2 * closeout_open_positions` req/s（每仓位每轮 2 次 `/book`）。
- Auto scanner 压力近似：`unique_token_fetches / effective_scan_interval` req/s（同周期 token `/book` 去重缓存后，默认间隔 20s，可在高压下自适应拉长到 `scan_adaptive_max_interval_ms`）。
- 以上三者是可叠加流量；若叠加重试，实际请求会超过名义值并放大 429 风险。

## 5. Remediation Strategy
### L-001 / AB-042: Global Request Budget
- 引入跨模块共享的请求预算器（至少覆盖 `/book`，可扩展到 Gamma）。
- scanner/monitor/recovery 在发请求前 MUST 申请预算；预算不足时执行受控延迟或跳过本轮。
- 配置新增预算上限与 burst 参数，默认值以 paper 稳定优先。

### L-002 / AB-043: Rate-Limit-Aware Retry
- 将 `429` 明确映射到 `RateLimitError`，并优先遵循 `Retry-After`。
- 退避策略从“线性”升级为“指数 + 抖动”，避免同相位重试。
- 对连续 429 场景增加熔断/降频，避免 scanner 与 monitor 同时重试风暴。

### L-003 / AB-044: Monitor Polling Decoupling
- monitor 从“全仓位串行扫一遍”改为“有界并发 + 时间分片调度”。
- 为每个持仓引入最小刷新间隔与 deadline 优先级，避免个别慢请求拖住全局。
- 退出信号优先级高于常规扫描，保证回笼路径延迟可控。

### L-004 / AB-045: Scanner Pressure Governance
- closeout/short-cycle 模式设置更保守的默认 worker cap 与动态降载逻辑。
- 分离“候选发现频率”和“候选确认频率”，减少对同一 token 的重复 `/book` 拉取。
- 当 429 或超时上升时，自动拉长 `scan_interval_ms` 并降低 workers。

### L-005 / AB-046: Recovery Path Hardening
- REST snapshot 请求补充 timeout 与错误分类。
- recovery 与切盘连接流程纳入同一预算器与并发上限。
- 为恢复路径定义最大恢复时延 SLA，超阈值触发降级事件而非静默卡住。

### L-006 / AB-047: Observability and Regression Guards
- 增加请求健康指标：`429_rate`、`retry_attempts`、`retry_amplification`、`budget_denied`、`monitor_loop_latency`、`scan_cycle_latency`。
- 将“无持续 429 风暴、预算命中稳定、关键循环延迟受控”纳入回归门禁。
- 外置报告脚本增加请求效率维度，支撑参数调优闭环。

## 6. Execution Sequence
1. `L-001 / AB-042`: 先统一请求预算入口，建立“总闸门”。
2. `L-002 / AB-043`: 在总闸门下改造重试退避，防止限流阶段自激。
3. `L-003 / AB-044`: 优化 monitor 调度，降低退出信号路径延迟。
4. `L-004 / AB-045`: 治理 scanner 压力并引入自适应降载。
5. `L-005 / AB-046`: 补齐恢复路径超时与并发控制。
6. `L-006 / AB-047`: 完成可观测性和回归门禁，固化长期稳定性。

## 7. Completion Contract
- 每个 `L-*` 完成时 MUST 同步更新：
  - `docs/BACKLOG.yaml` 对应 item 的 `status`。
  - 本文档 `Main Issues` 表中的 `Status`。
  - 若契约变更涉及配置、错误、观测与测试规则，更新对应规范（`CONFIG_SPEC`/`ERROR_POLICY`/`OBSERVABILITY_SPEC`/`TEST_STRATEGY`）。
- 每个 `L-*` 完成时 MUST 至少通过：
  - `cargo fmt --all --check`
  - `cargo clippy --all-targets --all-features -- -D warnings`
  - `cargo test --all`
  - `./scripts/pre-commit.sh`
  - `./scripts/doc-audit.sh`
