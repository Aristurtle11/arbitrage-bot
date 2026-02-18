# MODEL_HARDENING_PRIORITY_PLAN

## Meta
- version: 0.1
- status: completed
- owner: dzc
- updated_at: 2026-02-18
- source_of_truth: `docs/BACKLOG.yaml`

## 1. Priority Declaration
- 本文档在当前阶段为**最高优先级执行清单**，覆盖“必须完善 + 建议完善”问题。
- 在 `M-001` 到 `M-004`（Must）完成前，非必要策略扩展与低优先级优化 SHOULD 后置。
- 执行顺序 MUST 按本文档编号推进；如需并行，MUST 在 `docs/BACKLOG.yaml` 显式更新依赖。

## 2. Main Issues
| ID | Type | Severity | Problem | Evidence | Backlog Item | Status |
| --- | --- | --- | --- | --- | --- | --- |
| `M-001` | Must | High | complement 去风险卖出信号对 `edge_after_fee_bps` 做了“美化”（最小 1 bps），导致负边际强制退出语义与执行契约不一致。 | `crates/app/src/orchestrator.rs:1841`；`crates/engine-execution/src/lib.rs:320` | `AB-035` | done |
| `M-002` | Must | High | complement/closeout 持仓状态仅驻留内存，进程重启后无法恢复在途头寸与资金回笼流程。 | `crates/app/src/orchestrator.rs`（`load_*_positions_state` / `persist_*_positions_state` / run 启动重建 open-position） | `AB-036` | done |
| `M-003` | Must | High | 多腿成交不平衡场景仅告警，无修复/对冲工作流，存在裸露单腿风险。 | `crates/app/src/orchestrator.rs`（`sync_complement_monitor_with_executions` + `execute_complement_repair_plan` + `complement_frozen_pairs`） | `AB-037` | done |
| `M-004` | Must | High | 缺少覆盖“退出触发 + 重启恢复 + 资金回笼”组合路径的集成回归，改动后回归风险高。 | `crates/app/src/orchestrator.rs`（`exit_recovery_capital_recycle_path_is_regression_guarded`）+ `docs/TEST_STRATEGY.md` 组合路径门禁条款 | `AB-038` | done |
| `M-005` | Should | Medium | orchestrator 仍承载过多细节（约 6.7k 行），监控/恢复/编排耦合度偏高。 | `crates/app/src/orchestrator.rs` + `crates/app/src/orchestrator/monitor_state.rs` + `crates/app/src/orchestrator/monitor_sync.rs`（monitor/recovery 逻辑已拆分为子模块） | `AB-039` | done |
| `M-006` | Should | Medium | 交易行为报告偏向总量统计，缺乏资金效率与周转质量指标。 | `scripts/report-trade-activity.sh` 已支持资金利用率/周转/持仓时长、策略+退出触发拆分、`--run-id + --compare-run-id` 对比 | `AB-040` | done |
| `M-007` | Should | Medium | `AB-024` 仍处于“14 天观测后启动”状态，需要补齐启动门槛与输入产物，避免长期挂起。 | `docs/BACKLOG.yaml` 已补齐 `AB-024.activation_checklist`（输入清单/通过条件/失败处理/评审模板/on-pass 动作） | `AB-041`（衔接 `AB-024`） | done |

## 3. Execution Sequence
1. `M-001 / AB-035`: 先修复强制退出语义与执行契约一致性。
2. `M-002 / AB-036`: 再补齐持仓持久化与重启恢复闭环。
3. `M-003 / AB-037`: 落地不平衡腿修复/对冲流程，封堵裸露风险。
4. `M-004 / AB-038`: 补齐集成回归门禁，固化前 3 项行为。
5. `M-005 / AB-039`: 在行为稳定后继续拆分 orchestrator，降低维护成本。
6. `M-006 / AB-040`: 强化收益效率与资金利用率观测口径。
7. `M-007 / AB-041`: 完成 `AB-024` 启动门槛与输入准备，满足条件后立即推进 `AB-024`。

## 4. Completion Contract
- 每个 `M-*` 完成时 MUST 同步更新：
  - `docs/BACKLOG.yaml` 对应 item 的 `status`。
  - 本文档 `Main Issues` 表中的 `Status`。
  - 若改动影响契约边界，更新对应规范（`ARCHITECTURE`/`INTERFACE_SPEC`/`DOMAIN_MODEL`/`CONFIG_SPEC`/`ERROR_POLICY`/`OBSERVABILITY_SPEC`/`TEST_STRATEGY`）。
- 每个 `M-*` 完成时 MUST 至少通过：
  - `cargo fmt --all --check`
  - `cargo clippy --all-targets --all-features -- -D warnings`
  - `cargo test --all`
  - `./scripts/pre-commit.sh`
  - `./scripts/doc-audit.sh`
