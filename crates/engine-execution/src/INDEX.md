# crates/engine-execution/src/INDEX

目录定位（Directory Position）：
- 本目录承载执行层实现代码。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [lib.rs](lib.rs) | 执行实现 | paper 执行状态机（accepted/partial_fill/filled/cancelled/rejected）、费用与估算 PnL、确定性执行事件 ID |
