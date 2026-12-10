# 组合事件执行器 — IMPLEMENT

状态：**待执行实施任务**。先读[SPEC.md](SPEC.md)与[VERIFY.md](VERIFY.md)，按本文件推进；不要只再次生成同一份计划。本文件不改变规则和验收门槛。

## 1. 必读材料与事实来源

先阅读 `/home/jianl/ops/AGENTS.md`、仓库 `AGENTS.md`，再读：

1. [项目代理规则](../../AGENTS.md)、[公共契约](../../COMMON_CONTRACTS.md)、[架构](../../ARCHITECTURE.md)。
2. Step06的 [SPEC](../../steps/06_event_detector/SPEC.md)、[IMPLEMENT](../../steps/06_event_detector/IMPLEMENT.md)、[VERIFY](../../steps/06_event_detector/VERIFY.md)、[实际交付结果](../../steps/06_event_detector/RESULTS.md)。
3. 涉及Step7关联时读其 [SPEC](../../steps/07_regime_detector/SPEC.md) 与 [RESULTS](../../steps/07_regime_detector/RESULTS.md)。
4. [用户确认记录](../../../configs/research/treasury_2025_q1/events/composite_rules.v2.confirmation.json)。
5. **权威规则**：[composite_rules.v2.uncalibrated.json](../../../configs/research/treasury_2025_q1/events/composite_rules.v2.uncalibrated.json)。预期文件SHA-256为 `c0839d8a151274a17d28c23ffbacb314613ccbf481aa700d74d1cd0f67812db5`，启动时按确认记录验证。
6. [规则决策解释](../../../configs/research/treasury_2025_q1/events/COMPOSITE_RULE_DECISIONS.md)、[基础配置使用说明](../../../configs/research/treasury_2025_q1/events/USAGE.md)。

代码定位：

- `quantsage_discovery/research/detectors/events.py`：基础表schema、状态和默认参数。
- `detectors/common.py`：冻结FeatureResult验证、value/audit、gap与availability约束。
- `detectors/runtime.py`、`regime_runtime.py`：产物发布、身份、恢复的可复用模式；不盲目复制整文件。
- `research/rpc.py`：现有owner、队列调度与2个执行worker。
- `core/registry.py`：Run/Stage/dispatch与schema迁移；`core/artifacts.py`：hash及产物事务。
- `research/execution.py`：Step3–5的receipt恢复、缓存验证与run执行锁。
- `tests/test_event_detector.py`、`test_research_execution.py`、`test_research_owner_rpc.py`：现有故障恢复测试模式。

repo有大量既有未提交修改。开始先git status，只修改本任务必需文件，不清理、回退或覆盖其他工作。规则JSON中的英文说明不是可eval的程序。

## 2. 开始时的盘点，不依赖本对话中的旧状态

1. 记录代码revision、依赖版本、规则文件/确认记录hash。
2. 确认原12个上游run、所选item/session产物和Step6输入是否实际存在。run列表摘要可能滞后；结合dispatch、stage进度、发布回执和实际产物判断，不能把NOT_STARTED直接解释为从未执行。
3. 检查规则需要的原值与Step6 score/trigger/checkpoint是否能满足因果重放；缺的输入明确报错，不偷偷运行上游。
4. 检查当前owner及正在运行的任务。开发、迁移、故障测试用独立临时Registry。不得在持有主库writer时启动第二个writer，不停止/重启正在计算的生产owner。
5. 原Q1 Study/split的Step3–5范围不自动扩大。新组合Run必须记录合法执行scope和输入授权；规则确认不等于修改原冻结split。

## 3. 实现结构与接口

建议新增两个实质模块，文件名可按repo规范调整：

```text
research/detectors/composites.py
  配置/规则编译、三值predicate、纯状态机、稳定ID
research/detectors/composite_runtime.py
  输入预检、按时间流式读取、checkpoint、发布及Run生命周期
```

允许为适配和schema另拆文件，但不要增加仅转发参数的空层。纯状态机不直接操作Registry或读取Parquet；runtime不重新定义业务阈值。

## 4. 分阶段实施顺序

| 增量 | 交付 | 进入下一步条件 |
|---|---|---|
| A：契约与适配 | 严格config/schema、规则编译、输入预检/冻结、错误码、空产物 | 配置/缺失/冲突/版本及时间证据测试通过 |
| B：纯状态机 | 七规则、两个profile、父恢复、方向/结束/invalid | 手工可算fixture逐点断言通过 |
| C：运行与恢复 | 流式runtime、产物、receipt、checkpoint、幂等 | 分块/scope/崩溃矩阵通过 |
| D：后台调度 | typed队列/RPC/CLI、迁移兼容、独立owner | 重复请求、客户端退出与owner恢复测试通过 |
| E：可选Step7注释 | 冻结as-of关联、缺状态、版本语义 | 不改变基础事件决定/ID，未来状态变化不影响过去 |
| F：真实小集成与报告 | 精确refs/hash、资源/质量、命令及限制 | 完成VERIFY验收，不声称预测有效 |

每个增量应可审阅、可测试。依赖顺序执行，subagent无需再生成同一份计划或请求已确认的业务选择。

## 5. 共享调度的依赖与协作

后台部分复用[Event Run调度SPEC](../event_run_scheduling/SPEC.md)。先检查当前工作树是否已有task_kind、migration、RPC与worker路由；已有则扩展composite类型，无则与共享调度任务明确依赖及迁移顺序，不创建第二个dispatch表或并发池。

组合的配置/适配/纯状态机/独立runtime不依赖基础Event Run排队完成，但实际所需Step6产物必须合法齐备。基础调度和组合模块可以分别开发；共享Registry/RPC迁移需协调，不能两个subagent同时覆盖迁移编号。仅在用户明确派发时启动subagent，本轮文档整理不启动任何执行者。

首增量须把SPEC公共接口、Arrow表schema、错误映射和受控规则编译落为真实代码；不保留空壳。每个增量完成后运行VERIFY对应测试，状态报告区分真实实现、synthetic验证、真实集成与部署。

## 6. 可直接交给 subagent 的任务

使用独立的最新提示词：[SUBAGENT_PROMPT.md](SUBAGENT_PROMPT.md)。正文可完整复制给新subagent，无需继承整段对话。

提示词按顺序覆盖两阶段：A实现或验证复用基础Event Run调度，B实现组合执行器并扩展同一队列。旧单段提示词不再重复维护，防止与SPEC/VERIFY或基础调度接口漂移。

本轮仅更新提示词，不启动subagent，也不授权自动部署主服务。
