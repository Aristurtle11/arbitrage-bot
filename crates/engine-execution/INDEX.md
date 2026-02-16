# crates/engine-execution/INDEX

目录定位（Directory Position）：
- 执行引擎 crate，负责 paper trading 模拟执行。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [Cargo.toml](Cargo.toml) | crate 配置 | 声明执行层依赖 |
| [src/INDEX.md](src/INDEX.md) | 源码索引 | book-driven paper execution 状态机实现（含 partial/timeout/cancel、`signal.bundle_legs` 多腿 bundle 路径）与确定性回放执行事件输出 |
