# Subagent 实施任务：基础事件调度与组合事件执行器

以下正文可直接作为独立subagent的任务提示。它要求后续实施，不代表当前已经运行或部署。

---

你在 `/data/src/quant_sage` 工作。请完成“基础 Event Run 接入现有调度框架”和“已确认组合事件执行器”，按以下顺序实际实现、测试并交付，不要仅再次生成计划。

## 1. 先读取权威说明

在任何机器修改前阅读 `/home/jianl/ops/AGENTS.md`，然后读取仓库 `AGENTS.md`、`docs/AGENTS.md`、公共数据/时间契约，以及下列文件：

1. `docs/modules/event_run_scheduling/SPEC.md`
2. `docs/modules/composite_events/SPEC.md`
3. `docs/modules/composite_events/IMPLEMENT.md`
4. `docs/modules/composite_events/VERIFY.md`
5. `configs/research/treasury_2025_q1/events/composite_rules.v2.uncalibrated.json`
6. `configs/research/treasury_2025_q1/events/composite_rules.v2.confirmation.json`

按上述SPEC/IMPLEMENT继续读取Step06、Step07相关规格和现有实现。旧 `IMPLEMENTATION_AND_VALIDATION.md` 现在只是导航，不是另一份独立需求。

用户确认的规则文件SHA-256是 `c0839d8a151274a17d28c23ffbacb314613ccbf481aa700d74d1cd0f67812db5`；按确认记录验证，保持冻结文件不变。代码版本、输入版本和实际执行身份另行记录。

## 2. 已确认决策，不再重复询问

- holding_1h为主profile，fast为对照。
- 阈值和持续窗口采用当前值作为**未校准基线**，不自动搜参、不用未来收益挑参数。
- 流动性收缩要求容量组与成本组都支持；相关item和不同detector不得重复计票。
- 流量增强关闭；跨日事件暂不考虑。
- 缺失、因果时钟、ID、scope、结束/重新触发和冻结恢复参照，按已确认规则及SPEC工程约定实现。
- Step7为可选因果注释，不阻塞基础组合，不使用未来平滑或后来确认的状态回填。

只有发现无法由SPEC解决的实质业务冲突，才说明具体歧义和影响。规则文件里的executable=false是历史实现状态，不得为了运行改写冻结规则；用新的运行配置和已实现版本控制执行。

## 3. 开始先检查当前工作树和运行事实

执行只读盘点，记录git status、现有实现/测试、数据库schema、owner及任务状态。仓库有其他未提交工作，禁止清理、回退或覆盖无关修改。

不要假设typed dispatch尚未实现，也不要假设文档中的旧任务状态仍是现在的状态。已有代码必须核对测试和实际契约后复用；部分实现要补齐，而不是重建第二套系统。

Run列表摘要可能滞后，不能仅凭NOT_STARTED声称从未执行；必要时结合dispatch、stage进度、回执和产物核实。不得停止、重启或故障注入主owner，也不得打断现有长任务。

## 4. 阶段A：基础 Event Run 调度

按 `event_run_scheduling/SPEC.md` 完成或验证复用：

- 将事件准备/注册与数值执行分离；提交时冻结实际FeatureResult、value/audit和配置hash，worker不能重新选择最新输入。
- Event Run复用现有确定性身份；同请求、同身份复用，同key不同请求冲突。
- 复用同一Registry、owner、持久队列和worker池，持久化feature/event类型并受控路由。不得让event误走Step3–5执行器。
- 注册不自动执行；execute/resume幂等入队；缺依赖明确拒绝，不自动补算或引入等待DAG。
- 实现RPC/CLI、有界真实状态、进度、锁、checkpoint及发布恢复。
- 新迁移向后兼容旧feature任务；保留直接事件入口在独立库的合法使用，不绕过主库writer锁。
- 证明提交客户端退出后owner继续运行，以及独立owner崩溃恢复不重复发布。

若阶段A已经有完整实现，不重复修改迁移或增加新队列；给出通过证据，补必要缺口后继续阶段B。

## 5. 阶段B：组合事件执行器

按组合SPEC和IMPLEMENT顺序完成：

1. 严格配置、规则编译、输入冻结/覆盖预检、Arrow输出schema及稳定错误码；不eval英文规则或任意表达式。
2. 七类规则与两个profile的纯状态机，三值predicate、真实经过时间确认、方向切换、结束、父收缩/恢复及零MAD处理。
3. 有界流式runtime、原值及因果基础事件重建、稳定ID、scope承接、证据表、质量、checkpoint和幂等发布。
4. 在阶段A同一typed dispatch上扩展composite类型，复用共享execute/resume/get/list，不建立第二个队列、worker池或状态真相。
5. 完成SPEC规定的可选Step7 as-of注释；缺状态保留null，基础事件决定/逻辑ID不变，注释输入变化使用新的产物身份。
6. 真实小范围集成和可执行示例；条件缺失时如实报告具体缺项，不能虚构输入或完成结果。

基础事件依赖Step3–5的已发布结果，组合依赖所选基础事件产物，不等于需要实现一个新的全局DAG调度器。共享Registry/RPC/migration若已有其他任务正在修改，协调变更归属和迁移顺序，不覆盖对方工作。

## 6. 必须遵守的时间与研究边界

原值有效不等于基础异常已预热，按实际predicate依赖判断；没有价格shock不等于价格没有变化。降采样不能丢掉网格间短冲击。

不使用最终episode峰值、结束时间或最终时长判定历史状态。known availability严格门控；unknown沿用research_only假设回放与null派生时间。缺失不能当false、零价格变化或正常流动性。

不修改旧FeatureSet、split和已发布事件，不用填充跨越午休/隔夜。scope改变只裁剪发布；按SPEC回放完整授权历史或匹配checkpoint。

不要实现联合预测模型、未来结果标签、跨日特征、流量增强、交易下单或新Web页面，不创建这些模块的空壳。

## 7. 验证与环境

所有schema迁移、kill、锁竞争、socket和后台恢复测试均使用独立临时Registry/owner；不在主服务做故障注入。真实小集成使用合法冻结的小scope，禁止自动重算全季度。

逐项落实Event Run调度SPEC的验收矩阵和组合VERIFY的33条验收项。fixture应有真实序列化value/audit/score/trigger/manifest，逐点断言数值、时间、状态与ID；不能只用mock返回值证明算法正确。

至少覆盖：

- 参数/hash/覆盖错误、合法空输入、常量/无信号及全部无效。
- 4点/19点确认边界、反向、两组证据、恢复冻结参照、失效/过期和可选背景缺失。
- 固定审计快照的未来不变性、scope/chunk等价、checkpoint身份拒绝。
- 重复submit/execute/resume、直接与队列入口锁竞争、publish/DB/checkpoint崩溃窗口。
- 旧feature/event兼容、typed路由及总并发、真实进度、客户端断开和owner重启。
- Step7缺失/迟到/模型换版与注释不改变基础事件。

新增测试文件后，按两份SPEC/VERIFY实际运行对应pytest、Ruff和git diff --check；遇到失败要定位修复，不通过跳过或降低门槛取得完成结论。已通过的检查无需无理由重复全量运行。

## 8. 最终交付与停止边界

交付真实代码、schema迁移、fixtures、测试、可执行小配置、使用及迁移/回滚说明，并分别填写：

- `docs/modules/event_run_scheduling/RESULTS.md`
- `docs/modules/composite_events/RESULTS.md`

报告精确命令、通过数、失败/跳过项、实际Run及产物refs/hash、资源开销和限制；区分算法、后台集成、真实数据集成和部署状态。更新实现状态时新增扩展条目，不改写原Step06完成历史。

没有真实输入时，完成可独立推进的实现和synthetic验证，明确标注真实集成未完成，不伪报整体完成。只有有证据满足验收才标完成。

不要自动部署、重启主owner、迁移主库或执行季度批量任务。需要生产动作时，先完成可审阅代码、测试和部署方案，最后报告具体动作及影响。本任务的正常终点是可审阅实现与独立验证，不是生产部署。
