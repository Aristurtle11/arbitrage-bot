# crates/app/src/INDEX

目录定位（Directory Position）：
- 本目录为应用运行入口源码目录。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [main.rs](main.rs) | 进程入口 | 支持 mock/polymarket source 切换、`--market-slug` 自动解析 token ids、`--strategies` 启用策略插件（默认 `book_edge_v1`，支持 `complement_arb_v1` 与 `closeout_prob_v1`）；`closeout_prob_v1` 在启动和选市切换时会按 token 精确匹配 `clob_token_ids` 解析 `endDate` 元数据并执行 2h 尾盘约束；auto closeout 扫描优先下推官方 Gamma 时间窗过滤（`end_date_min/end_date_max`）并收紧到 `0.8 <= dominant_prob < 0.98` 的候选，扫描阶段采用分页拉取并覆盖 2h 窗口全量候选，`/book` 读取带重试退避与失败汇总告警；接入 `MarketStateStore`、`RiskGuard` 串联策略/执行/存储；支持 `--market-select-mode auto` 在 app 内按策略语义并发扫描候选（互补套利或 closeout）并按阈值动态切换 active pair（切换阶段若新连接/策略构建失败则告警并跳过本次切换，保持旧链路继续运行）；新增 closeout 持仓独立监控协程：仅在买单真实成交后登记持仓，独立轮询持仓腿概率并在 `>=0.99` 或到期时发出 sell 信号，卖单执行结果再回写仓位状态；机会进入执行前会注入运行时市场上下文（`runtime.market_slug/active_market_ids/active_market_option_labels/active_market_end_ts_ms`）以支持 execution 事件可追溯，并在 `paper_order_submitted`/`paper_order_updated` 与 execution 持久化 payload 中补充 `signal_side/pair_leg/option_label` 以明确成交腿身份；raw 消息在 normalizer 前会按 active market `end_ts_ms` 过滤闭盘事件并输出低噪 `closed_market_raw_dropped`（debug）避免闭盘缺字段噪音，并在 polymarket 模式下尝试热切换 WS 订阅移除闭盘 token（`closed_market_unsubscribe_applied`）；`data_integrity_error` 日志会带 `event_id/market_id/market_slug/pair_leg/option_label`（`missing_best_bid` 额外标注 `missing_best_bid_leg`）以便快速定位缺字段发生在哪条腿；支持 `signal.bundle_legs` 机会的 bundle 风控校验；支持 `--run-mode low-latency|debug-replay`（默认低延迟）并按模式切换事件持久化范围；支持 `--max-events -1` 无限运行语义；支持数据完整性阈值告警参数（rate/min-samples/consecutive） |
| [risk_guard.rs](risk_guard.rs) | 风控守卫 | 提供执行前风险判定（单笔上限、总敞口、冷却窗口、重入锁、熔断阈值；含 bundle 的 leg-level + bundle-level 校验；买单在 `now_ms >= end_ts_ms` 时按 `RISK_MARKET_CLOSED` 拒绝）与拒单执行事件构造，输出机器可读 `RISK_*` 原因码；维护 paper 资金池（默认 50）、买入扣减与卖出回款，以支持“余额耗尽停止下单、回款后继续下单”语义 |
