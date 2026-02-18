# crates/adapters-market/src/INDEX

目录定位（Directory Position）：
- 本目录承载市场适配实现。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [lib.rs](lib.rs) | 市场适配实现 | mock 流（支持有限事件与无限事件两种模式）、Polymarket WS/REST adapter（支持数组盘口快照 + `price_changes` 增量）、统一 `/book` top-of-book 拉取/解析 helper（供 scanner 与 closeout monitor 复用，内置重试与错误分类）、断线重连+REST fallback（重连失败时持续退避重试，不因瞬时 TLS/网络抖动直接退出主链路）、有界去重协调器（防止 dedup key 长时无界增长）、带语义校验的数据归一化器（schema/invariant，缺失上游 timestamp 直接拒绝，且按消息形态执行必填字段校验并拒绝未知形态） |
