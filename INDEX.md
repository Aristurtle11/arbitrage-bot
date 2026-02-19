# INDEX

根目录定位（Root Position）：
- 本文件是项目根目录的结构索引，用于声明当前成员及其职责位置。
- 任何根目录成员变更都需要在同一提交中同步更新本文件。
- 项目业务目标与边界以 `docs/PROJECT_CHARTER.md` 为唯一真理来源。
- 当前根目录已支持 mock 与真实 Polymarket endpoint adapter 的运行命令，支持 `--market-slug` 自动解析 token ids、`--strategies` 策略插件启用，并包含 AB-013 数据闸门、AB-015 策略可执行字段、AB-016 执行前风险守卫、AB-017 book-driven paper execution、AB-018 外置交易行为观测报告、`--run-mode low-latency|debug-replay` 双模式运行基线、AB-019 严格字段门禁与数据完整性阈值告警、AB-020 互补套利策略基线（`complement_arb_v1`）、AB-021 多腿 bundle paper execution、AB-022 候选市场扫描脚本、AB-023 App 内候选池自动管理（`--market-select-mode auto`）、AB-025 尾盘高胜率策略基线（`closeout_prob_v1`）、AB-026 closeout 自动选盘集成（auto 下按 2h+概率筛候选并动态切盘）、AB-027 外置结算对账脚本（基于赢家 token 核算 settled PnL）、AB-005 运行 smoke 校验，以及“App 主链路最小化 + 精简外置脚本集”实践说明（见 `README.md`）。
- 当前云端容器默认参数已切换为常驻运行基线（`--max-events -1`），并默认运行 `complement_arb_5m_v1` 自动选盘策略（`--market-select-mode auto`）；同时补充 `docker-compose.5m.yml` 与 `docker-compose.mid.yml` 两套分档 compose（分别对应 `complement_arb_5m_v1` 与 `complement_arb_mid_v1` 运行），默认内置策略分档风控（`5m`: `min_edge_bps=5`、`reentry_lock=5s`、`circuit=20`；`mid`: `min_edge_bps=8`、`reentry_lock=120s`、`circuit=15`），其中 `docker-compose.5m.yml` 保持 `RUST_LOG=debug` + `restart=no` 以便单实例 Time Limit 验证；另提供 `scripts/deploy-docker.sh` 一键构建+启动入口（兼容 `docker compose`/`docker-compose`）。

| 成员 | 地位 | 功能 |
| --- | --- | --- |
| [Cargo.toml](Cargo.toml) | Rust workspace 根配置 | 管理成员 crate 与共享依赖版本 |
| [Dockerfile](Dockerfile) | 容器构建配置 | 以多阶段构建方式打包 `app` release 二进制用于云端运行 |
| [docker-compose.yml](docker-compose.yml) | 容器编排配置 | 定义单实例默认运行参数（当前默认指向 `paper + auto + complement_arb_5m_v1`） |
| [docker-compose.5m.yml](docker-compose.5m.yml) | 容器编排配置 | 定义 `complement_arb_5m_v1` 单实例验证/长时运行参数（默认 `RUST_LOG=debug`，并内置短周期风控分档参数） |
| [docker-compose.mid.yml](docker-compose.mid.yml) | 容器编排配置 | 定义 `complement_arb_mid_v1` 长时运行参数（独立容器、独立输出文件，并内置中周期风控分档参数） |
| [README.md](README.md) | 项目入口 | 说明项目阶段、范围与快速使用方式 |
| [.gitignore](.gitignore) | 仓库忽略规则 | 统一忽略构建产物、环境文件与本地临时文件 |
| [.dockerignore](.dockerignore) | Docker 构建忽略规则 | 限制构建上下文体积，排除 `target`、`data` 与本地临时文件 |
| [AGENTS.md](AGENTS.md) | L1 意识层规则 | Codex 对话启动时加载的项目级治理规则（含 session 启动文档引导、过程回查要求、以及“Rust App 主链路最小化 + 非核心能力外置”强约束） |
| [.fractal-config](.fractal-config) | L4 配置 | 定义审计扫描范围、扩展名、排除目录、AI 审计开关 |
| [fractal-autonomy-system.md](fractal-autonomy-system.md) | 方法论文档 | 分形自治系统完整方法与原理说明 |
| [crates/INDEX.md](crates/INDEX.md) | Rust 代码索引 | 约束 app/domain/adapters/engine 分层结构 |
| [.github/INDEX.md](.github/INDEX.md) | CI 索引 | 声明工作流目录与质量门禁配置 |
| [data/INDEX.md](data/INDEX.md) | 本地运行数据目录 | 存放 JSONL 事件输出与调试运行产物 |
| [docs/INDEX.md](docs/INDEX.md) | 文档子索引 | 聚合项目章程、AI 流程、backlog 与集成说明 |
| [scripts/INDEX.md](scripts/INDEX.md) | 脚本子索引 | 提供 pre-commit 与全量审计执行入口 |
| [.codex/skills/fractal-doc-check/SKILL.md](.codex/skills/fractal-doc-check/SKILL.md) | 语义校验 Skill | 为 L3/L4 提供可选 AI 语义一致性检查规则 |
