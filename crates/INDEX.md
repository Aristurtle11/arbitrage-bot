# crates/INDEX

目录定位（Directory Position）：
- 本目录承载 Rust workspace 的业务实现代码。
- 各 crate 按领域边界拆分，避免跨层耦合。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [app/INDEX.md](app/INDEX.md) | 应用编排层 | 进程入口与运行时调度 |
| [domain/INDEX.md](domain/INDEX.md) | 领域层 | 核心模型、错误类型、trait 契约 |
| [adapters-market/INDEX.md](adapters-market/INDEX.md) | 市场适配层 | 行情输入、去重合并、归一化 |
| [engine-strategy/INDEX.md](engine-strategy/INDEX.md) | 策略层 | 机会检测逻辑 |
| [engine-execution/INDEX.md](engine-execution/INDEX.md) | 执行层 | paper trading 模拟执行（含多腿 bundle 路径） |
| [adapters-storage/INDEX.md](adapters-storage/INDEX.md) | 存储适配层 | 事件持久化与回放查询 |
