# TEST_STRATEGY

## Meta
- version: 0.2
- status: draft
- owner: dzc
- updated_at: 2026-02-18
- source_of_truth: `docs/PROJECT_CHARTER.md`

## 1. Goal
建立 AI 可执行的测试分层与门禁标准，确保每次迭代不破坏关键链路。  
MVP 关注稳定性和可回归，不以性能压测为主。

## 2. Test Pyramid
| Layer | Scope | Requirement |
| --- | --- | --- |
| Unit | 纯函数、模型校验、状态机 | MUST |
| Integration | 模块间接口协作（ingestion/strategy/execution/store） | MUST |
| E2E | 行情到模拟执行完整链路 | SHOULD |
| Soak | 长时间稳定运行（24h） | SHOULD |

## 3. Mandatory Unit Tests
- `DOMAIN_MODEL` invariants 测试。
- Strategy 接口契约与错误分支测试。
- Paper execution 状态机测试。
- Config 加载与校验测试。

## 4. Mandatory Integration Tests
- WS 断线重连 + REST 补全路径。
- 恢复合并路径：`dedup -> reorder -> emit` 结果一致性测试。
- `MarketEvent -> OpportunityEvent` 协作路径。
- `OpportunityEvent -> RiskGuard -> ExecutionEvent` pass/reject 双分支协作路径。
- `OpportunityEvent -> ExecutionEvent -> EventStore` 协作路径。
- book-driven execution 回放确定性：同输入两次运行输出一致的执行状态序列与执行事件 ID。
- 外置交易行为观测 smoke：`report-trade-activity.sh` 基于样例输入校验文本/JSON 报告关键字段。
- 外置结算对账 smoke：`reconcile-settlement.sh` 基于机会/执行样例与公开市场结算结果，校验 resolved/pending 分类与 settled PnL 统计。
- 运行模式行为校验：`low-latency` 仅持久化终态执行事件，`debug-replay` 持久化全链路事件。
- 候选池自动模式校验：`market-select-mode=auto` 在无手工 market id 输入时可完成 bootstrap，并在阈值满足时执行 market pair 切换。
- 自动选盘策略模式校验：`market-select-mode=auto` 下 `complement_arb_v1/complement_arb_mid_v1/complement_arb_5m_v1/closeout_prob_v1` 的模式识别、冲突拒绝（多 auto 主策略同时启用）与缺失策略拒绝路径需覆盖。
- 数据完整性门禁：消息形态必填字段缺失应被拒绝（`missing_*`），未知形态应拒绝（`unknown_message_shape`）。
- 数据完整性阈值：连续错误阈值与错误率阈值触发逻辑需要单元测试覆盖。
- 套利策略校验：`complement_arb_v1` 需覆盖“成对 legs 就绪才发机会”“阈值抑制 no-op”“双腿配置缺失报错”；`complement_arb_mid_v1/complement_arb_5m_v1` 需覆盖 recurrence 过滤（`15m|hourly` 与 `5m`）与候选查询时间窗（未来 1h）。
- 尾盘高胜率策略校验：`closeout_prob_v1` 需覆盖“2h 时间窗 gating”“dominant leg 概率阈值（`0.8 < p < 0.98`）”“扣费后正边际 gating”“`p>=0.99` 提前止盈卖出信号”。
- 互补仓位退出监控校验：`complement_arb_*` buy fill 后需登记 pair 持仓；当 `sum(best_bid)` 达阈值或持仓超时需发出 bundle sell；卖单终态需回写持仓并释放资金。
- 监控调度校验（AB-044）：closeout/complement monitor 需覆盖“deadline 优先选取 + 最小刷新间隔 gating + 每轮 worker cap 并发上限”路径，验证仓位增长时不会退化为全仓位串行轮询。
- 扫描压力治理校验（AB-045）：auto scanner 需覆盖“closeout/short-cycle worker cap”“单周期 token `/book` 去重缓存”“429/timeout/fetch failure 压力下自适应降频降并发并可恢复”路径。
- 恢复路径硬化校验（AB-046）：REST snapshot/recovery 需覆盖“请求超时 + 错误分级（含 `RECOVERY_TIMEOUT`）+ 429 重试/预算反馈”；reconnect 需覆盖“最大恢复时长上限触发受控失败”路径。
- 限流与延迟观测回归（AB-047）：`/book` 拉取 telemetry 需覆盖“attempt/retry/429/budget-wait”计数；scanner 周期事件需覆盖 `retry_amplification/rate_limit_ratio/budget_denied_ratio/scan_cycle_latency_ms`；closeout/complement monitor 周期需覆盖 `monitor_loop_latency_ms` 与请求健康字段。
- 外置限流报告 smoke（AB-047）：`report-rate-limit-latency.sh` 需覆盖“文本 + JSON 输出字段存在性”与 run-to-run 对比路径。
- 扫描节奏契约回归（AB-048）：short-cycle scanner 需覆盖 `baseline + boundary 5-shot + T+30s fallback` 调度路径；边界触发事件需可追踪 `trigger/boundary_ts_ms/boundary_offset_ms`。
- WS idle-timeout 恢复回归（AB-048）：ingestion 需覆盖“读空闲超时触发 reconnect + snapshot recovery”路径，避免静默卡住。
- 持仓快照恢复校验：complement/closeout monitor 的仓位快照在重启后需恢复 open positions；无效或重复记录需跳过，跨 run 恢复需清除 `pending_exit`。
- 组合回归门禁（AB-038）：同一集成用例 MUST 同时覆盖 complement `target/max_hold/market_end` 退出触发、重启后仓位恢复继续退出、卖出后资金回笼可复用、重复卖出抑制（不重复下单/不重复执行事件）。
- 不平衡腿修复校验：当 complement bundle buy/sell 出现腿成交不平衡时，系统需触发 `complement_repair_v1` 单腿去风险卖出；修复失败时需进入 frozen pair fail-safe 并阻止同 pair 新开仓。
- 多腿执行校验：`engine-execution` 需覆盖“bundle 双腿成交时间线”与“任一 leg 拒绝导致 bundle 拒绝”路径；`RiskGuard` 需覆盖 bundle leg/bundle total 双层风控、余额不足拒单、市场重入锁、卖出回款释放资金路径。
- 幂等写入与重复消息处理路径。
- `adapters-storage` 关键路径测试：`append/load_range/flush/idempotency` 行为 MUST 覆盖，且去重缓存有界淘汰策略（eviction 后可再次写入）需有自动化测试。
- 优雅停机路径：`shutdown -> drain -> flush` 不丢关键事件。
- MVP 运行 smoke：`scripts/verify-mvp-smoke.sh` 验证 lifecycle/heartbeat/执行事件存在性。

## 5. E2E Baseline Scenario
1. 输入一段模拟行情序列（含断线和补全场景）。
2. 触发至少一个机会事件。
3. 产生至少一个模拟执行事件。
4. 执行回放，验证链路字段一致性。

## 6. Test Data Policy
- 测试夹具（fixtures）MUST 版本化。
- 实际线上敏感数据 MUST 脱敏后再入库。
- 回放样本 SHOULD 包含正常与异常混合场景。

## 7. CI Gate
- `cargo fmt --all --check`
- `cargo clippy --all-targets --all-features -- -D warnings`
- `cargo test --all`
- `./scripts/doc-audit.sh`

## 8. Post-MVP Extension Rules
- 引入 live trading 前 MUST 增加风控策略专项测试。
- 引入多市场扫描前 MUST 增加负载与背压测试。
