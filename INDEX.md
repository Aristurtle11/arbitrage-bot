# INDEX

根目录定位（Root Position）：
- 本文件是项目根目录的结构索引，用于声明当前成员及其职责位置。
- 任何根目录成员变更都需要在同一提交中同步更新本文件。
- 项目业务目标与边界以 `docs/PROJECT_CHARTER.md` 为唯一真理来源。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [README.md](README.md) | 项目入口 | 说明项目阶段、范围与快速使用方式 |
| [.gitignore](.gitignore) | 仓库忽略规则 | 统一忽略构建产物、环境文件与本地临时文件 |
| [AGENTS.md](AGENTS.md) | L1 意识层规则 | Codex 对话启动时加载的项目级治理规则（含 session 启动文档引导与过程回查要求） |
| [.fractal-config](.fractal-config) | L4 配置 | 定义审计扫描范围、扩展名、排除目录、AI 审计开关 |
| [fractal-autonomy-system.md](fractal-autonomy-system.md) | 方法论文档 | 分形自治系统完整方法与原理说明 |
| [docs/INDEX.md](docs/INDEX.md) | 文档子索引 | 聚合项目章程、AI 流程、backlog 与集成说明 |
| [scripts/INDEX.md](scripts/INDEX.md) | 脚本子索引 | 提供 pre-commit 与全量审计执行入口 |
| [.codex/skills/fractal-doc-check/SKILL.md](.codex/skills/fractal-doc-check/SKILL.md) | 语义校验 Skill | 为 L3/L4 提供可选 AI 语义一致性检查规则 |
