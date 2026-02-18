# ARCH_REMEDIATION_PLAN

## Meta
- version: 0.1
- status: done
- owner: dzc
- updated_at: 2026-02-18
- source_of_truth: `docs/BACKLOG.yaml`

## 1. Priority Declaration
- 本文档在当前阶段为**最高优先级执行清单**。
- 在 `R-001` 到 `R-006` 完成前，其他扩展性开发任务（含 PS-5 新增能力）SHOULD 后置。
- 执行顺序 MUST 按编号推进；若要并行，MUST 在 `docs/BACKLOG.yaml` 显式声明并更新依赖。

## 2. Main Issues
| ID | Severity | Problem | Evidence | Backlog Item | Status |
| --- | --- | --- | --- | --- | --- |
| `R-001` | High | `degraded_mode` 触发后仍继续策略与执行链路，违反“降级暂停机会输出”契约。 | `docs/ERROR_POLICY.md` `degraded_mode` 规则；`crates/app/src/main.rs` 主循环仍执行 `strategy.on_market_event`。 | `AB-028` | done |
| `R-002` | High | 机会载荷依赖 `serde_json::Value` + 字符串路径解析，跨模块契约脆弱且高耦合。 | `domain::OpportunityEvent.inputs` + app/risk/execution 多处手工 JSON 解析。 | `AB-029` | done |
| `R-003` | Medium | `crates/app/src/main.rs` 体量过大，编排/扫描/监控/网络/测试耦合在单文件。 | `crates/app/src/main.rs` 5400+ 行、100+ 顶层定义。 | `AB-030` | done |
| `R-004` | Medium | `/book` 拉取与 JSON 解析能力在多个层重复实现，边界漂移风险高。 | `adapters-market` 与 `app` 均实现 book fetch/parse；多处重复 decimal/time 解析。 | `AB-031` | done |
| `R-005` | Medium | 后台任务缺少统一监督与重启策略，异常退出后仅被动感知。 | `tokio::spawn` 任务未统一持有/监督 JoinHandle。 | `AB-032` | done |
| `R-006` | Medium | 去重状态无界增长与存储关键路径测试空缺，长期稳定性风险未覆盖。 | `HashSet` 去重长期运行增长；`adapters-storage` 无单测。 | `AB-033` | done |

## 3. Execution Sequence
1. `R-001 / AB-028`: 先修复行为正确性，确保降级策略与文档一致。
2. `R-002 / AB-029`: 再收紧跨模块数据契约，降低后续重构回归风险。
3. `R-003 / AB-030`: 拆分 app 编排层，恢复可维护模块边界。
4. `R-004 / AB-031`: 统一重复的数据访问/解析能力，减少实现分叉。
5. `R-005 / AB-032`: 为后台任务增加监督器与恢复策略。
6. `R-006 / AB-033`: 收口内存增长风险并补齐存储层测试基线。

## 4. Completion Contract
- 每个 `R-*` 完成时 MUST 同步更新：
  - `docs/BACKLOG.yaml` 对应 item 的 `status`。
  - 本文档 `Main Issues` 表中的 `Status`。
  - 若改动影响契约边界，还需更新对应规范文档（`ARCHITECTURE`/`INTERFACE_SPEC`/`ERROR_POLICY`/`TEST_STRATEGY`）。
- 每个 `R-*` 完成时 MUST 通过：
  - `cargo fmt --all --check`
  - `cargo clippy --all-targets --all-features -- -D warnings`
  - `cargo test --all`
  - `./scripts/doc-audit.sh`
