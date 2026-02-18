// @Input 依赖: [orchestrator 模块、risk_guard 模块、Tokio runtime]
// @Output 提供: [应用启动入口，负责初始化并委托 orchestrator 执行]
// @Pos 【身份】 应用二进制最小入口。
//      【权力】 启动异步运行时并调用编排模块。
//      【约束】 不承载业务编排细节，保持薄入口。

mod orchestrator;
mod risk_guard;
mod runtime_health;

use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    orchestrator::run().await
}
