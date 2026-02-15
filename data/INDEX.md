# data/INDEX

目录定位（Directory Position）：
- 本目录存放本地运行生成的事件输出与调试数据。
- 目录文件可保留，运行产物建议通过 `.gitignore` 忽略。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| `*.jsonl` | 运行产物 | 本地运行生成的事件存储结果（按命令参数动态命名） |
| [verify/INDEX.md](verify/INDEX.md) | 校验产物索引 | 一键同步校验脚本输出目录与报告的组织说明 |
