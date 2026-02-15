# crates/adapters-market/INDEX

目录定位（Directory Position）：
- 市场输入适配 crate，提供 mock 行情、断线重连与 REST fallback 归一化实现。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [Cargo.toml](Cargo.toml) | crate 配置 | 声明市场适配层依赖 |
| [src/INDEX.md](src/INDEX.md) | 源码索引 | mock stream、resilient ingestion、merge、normalizer |
