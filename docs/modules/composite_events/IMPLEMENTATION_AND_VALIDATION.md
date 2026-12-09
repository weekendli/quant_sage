# 组合事件执行器：规格、实施与验证入口

原一体化方案已拆分，后续以以下三份文档为准。本文件保留为导航，旧链接仍可使用；不再重复维护行为与验收正文。

| 文档 | 职责 |
|---|---|
| [SPEC.md](SPEC.md) | 范围、已确认规则、配置/输入/时钟、状态机、产物、幂等与后台接入契约 |
| [IMPLEMENT.md](IMPLEMENT.md) | 必读材料、代码定位、实施顺序、共享调度依赖及可直接派发的subagent任务 |
| [VERIFY.md](VERIFY.md) | 完整原验收矩阵、真实小集成、验证命令、报告及完成检查表 |

规则权威仍是[已确认v2未校准配置](../../../configs/research/treasury_2025_q1/events/composite_rules.v2.uncalibrated.json)及[确认记录](../../../configs/research/treasury_2025_q1/events/composite_rules.v2.confirmation.json)。holding_1h主用、fast对照；流量关闭、跨日排除；没有改动数值门槛。

后台复用[基础Event Run调度SPEC](../event_run_scheduling/SPEC.md)，组合模块扩展同一typed队列和worker路由，不另建调度系统。

直接派发使用[最新subagent提示词](SUBAGENT_PROMPT.md)：先完成或复用基础事件调度，再实现组合执行器，验收分别记录。

状态：文档已拆分，执行器与测试仍待实施，未启动subagent、任务或服务部署。
