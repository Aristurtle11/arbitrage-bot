# data/INDEX

目录定位（Directory Position）：
- 本目录用于存放本地运行产生的数据文件（主要是 JSONL 事件流）。
- 目录内容属于运行产物，允许按调试需要新增/清理文件。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [events_market_state_smoke.jsonl](events_market_state_smoke.jsonl) | 调试样例输出 | 市场状态聚合链路的本地 smoke run 事件记录 |
| [events_slug_smoke.jsonl](events_slug_smoke.jsonl) | 调试样例输出 | `--market-slug` 自动解析后的真实行情 smoke run 事件记录 |
