# crates/adapters-storage/src/INDEX

目录定位（Directory Position）：
- 本目录承载存储实现代码。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [lib.rs](lib.rs) | 存储实现 | append/load/flush 的 JSONL 实现（内置有界 idempotency 去重缓存，避免长期运行内存无界增长；含 append/load_range/flush/idempotency 关键路径单元测试） |
