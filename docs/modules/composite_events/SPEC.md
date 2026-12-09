# 组合事件执行器 — SPEC

状态：**待实现规格，不表示已交付或验收通过**。本轮为Step06的独立组合扩展，不自动改变基础event_engine_v1范围。

## 1. 任务目标与明确范围

在现有QuantSage中实现一个可独立运行、持久化、恢复和后台入队的组合事件执行器。消费冻结的Step3–5原值及Step6基础事件证据，执行已确认的七类规则；Step7只提供可选的事后流程中的因果关联标签，不作为基础组合前置。

本轮作为Step06的显式扩展，使用独立模块/配置/Run身份，不改写event_engine_v1的单特征算法或阈值。当前Step06规格排除跨因子确认的表述，指原event_engine_v1范围；本文是新增的独立组合模块任务，不能据此将原阶段默认为已经支持组合。

已确认业务范围：

- 主profile为holding_1h，fast为对照。
- 当前阈值与持续窗口是**冻结的未校准基线**；禁止自动搜参或用未来收益挑阈值。
- 流动性收缩必须有容量组与成本组两组证据。
- 流量增强关闭；跨日事件不在本轮范围。
- 按既有契约实现缺失、因果时钟、ID、scope及结束/恢复参照，无需逐条重复业务确认。

不实现交易下单、仓位管理、未来收益标签、监督预测器、复杂序列模型、跨日特征、全量季度自动补算或新Web页面。不要创建这些未来模块的空壳。

### 与“基础事件＋趋势交给另一个模型”的关系

本轮交付的是**可解释规则基线与可靠证据层**，不是替用户选择一个新的联合学习模型。完整保存原值/事件证据及可选状态概率，使后续能比较“原值”“原值＋基础事件”“再加Step7/组合事件”。未来无监督形态发现与含未来标签的60m预测应独立版本化、评估，不能混进本次规则确认。

## 2. 规则权威与文档边界

本模块规格版本为`composite_events_v1`，运行配置为`composite_engine_v1`，不改变已确认规则版本`2.0.0-uncalibrated`。数值门槛以已确认规则JSON及确认hash为准；输入、时钟、状态机、产物和执行边界以本SPEC为准；实施步骤见[IMPLEMENT](IMPLEMENT.md)，验收标准见[VERIFY](VERIFY.md)。英文规则说明不直接eval，工程适配解释必须落为确定性契约及测试。

完整事实来源与代码定位见[实施前必读](IMPLEMENT.md#1-必读材料与事实来源)。不得以拆分文档为由重新修改已确认业务门槛。

## 3. 公共接口与运行配置

期望公共能力：

```python
resolve_composite_config(document) -> ResolvedCompositeConfig
compile_confirmed_rules(rules_document, profile, enabled_rule_types) -> CompiledRules
preflight_composite_inputs(registry, config) -> FrozenCompositeInputs
CompositeProcessor.update(observation) -> DecisionDeltas
CompositeProcessor.snapshot() -> CheckpointState
run_composite_detector(registry, config, *, fault_hook=None) -> RunResult
```

接口类型和错误映射在首个增量落为版本化契约。不要把上述签名复制成未实现stub就提交完成。

### 运行配置的目标字段

新增严格schema `composite_engine_v1`，未知字段拒绝。首个增量生成可解析示例及JSON schema，至少包含：

| 字段 | 要求 |
|---|---|
| schema_version / enabled | 固定版本，显式启用 |
| rules_ref | 权威规则文件uri/content_hash；同时验证确认记录 |
| profile | holding_1h或fast；默认holding_1h |
| feature_set_ref | 原值所对应冻结FeatureSet，不能按别名猜配方 |
| feature_run_refs | 已有Step3–5结果允许集合 |
| base_detector_run_refs | 已完成Step6 Run白名单，解析为实际产物/hash |
| split_ref / scope | 冻结授权，实际合约/session及exclusive end |
| enabled_rule_types | 显式非空白名单；默认七类全部；真实小集成可显式选择子集 |
| availability_mode / unknown_availability_policy | research_only / event_time_replay |
| missing_dependencies | error；不调度上游 |
| resource_budget | 内存、批次、最大输入/网格/证据成员限制，超限明确失败 |
| step7_annotation | 默认disabled；可选已完成状态产物白名单、hash和时效政策 |

冻结规则中的executable=false是确认时的实现状态，不得为了运行而篡改不可变文件。新运行配置的enabled和实现版本决定是否可以执行；resolver明确区分规则元数据与运行开关，继续记录原规则hash。

## 4. 输入适配与因果证据

### 冻结与预检

- 校验所有选中Feature ref/version/definition hash、单列输出、单位、value/audit和基础detector配置/manifest/hash。
- 验证scope内每个期望合约/session/规则必需输入覆盖。只看到某feature在其他分区有结果不能通过预检；不要以只列出12个run冒充完整覆盖。
- 区分缺产物、合法空表、全部无效、可选背景缺失；未选项缺失不阻塞。基于enabled rules解析依赖，不无条件要求所有16项。
- 同一item/output/分区存在不同基础baseline或冲突结果时拒绝，不能静默择最新。
- 权威绑定基于原@2、core_1s/statistics_5s/structure_30s的统一基础证据。holding_1h组合网格10s只是因果降采样，不把5m基础baseline变成30m；更换基础配置形成新身份。

### 读取与重放

- 从同session/split的合法reset边界或匹配checkpoint回放，按证据可用顺序重建；每组合网格只更新一次。
- 原值使用backward-asof，主输入max age5s；可选price_dispersion背景6s、activity_structure背景35s。不跨无效记录/已知gap取旧值。
- 基础trigger按原始发生顺序消费；降采样时不能丢掉两个组合网格之间短暂发生又结束的价格冲击。其组合确认在证据可用后的首个组合网格，成员保留原触发时间。
- 当前合法score与基础CUSUM恢复/reset语义共同决定active状态。不能将最终EpisodeTable的end_time/peak/duration当成历史已知信息。
- 基础CUSUM在DISCRETE_CHANGE暂停时，不能仅因episode未关闭继续视作可判定的持续偏移。按基础status区分有效事件证据、暂停及不可用；离散trigger可按已确认规则单独贡献，不能伪造Z。
- 审计采用冻结快照和既有gap语义；未知audit availability按research_only传播，不能用文件mtime重建历史接收时刻。
- 完整原值条件与异常证据分开。没有price shock不等于价格未移动。

### Step7可选关联

只取同合约、合法scope中，在组合确认时刻已确认且可用的最新状态。保存模型版本、filtered概率、已确认状态及其当前已观察时长，不用未来平滑、最终episode时长或未来模型。缺状态保留null，不阻塞基础组合。

跨模型状态编号不可直接比较，不把未命名HMM编号自动解释为涨/跌；没有稳定语义映射时只保存统计身份。未知availability继续明确假设回放，不伪造真实detected_time。启用/更换Step7输入生成新的关联产物身份；基础组合逻辑ID不因可选注释改变，禁止覆盖旧产物。

## 5. 七类规则的实现要求

阈值、方向、持续时长、窗口和零MAD参照全部来自已确认JSON，不在代码写另一套默认值。按rule_type编译成受控谓词，禁止eval其英文描述或接收任意Python表达式。

| 规则 | 必须实现并验证的行为 |
|---|---|
| directional_pressure | fast以touch、小时版以broad为主；强反向另一盘口否决；买卖对称。price response仅注释，不反过来作为压力成立前提 |
| liquidity_contraction | 容量/成本两组各至少一项；不同detector不算不同item，不同相关item也不能顶替缺失证据组；每个确认网格都需满足 |
| price_impact | point/discrete起始一次发布；CUSUM-only独立子类型；成员base ID与新composite ID分开；持续确认是后来的独立关联事件，不回填 |
| pressure_price_divergence_proxy | 使用raw有符号位移<=0或>=0；记录flat/opposed注释；不称为已证实成交吸收 |
| visible_liquidity_recovery_proxy | 首候选冻结四项事前baseline；父事件确认时固定贡献项；仅原贡献项、两组均恢复且无原贡献项仍在stress；一次父事件一次成功恢复 |
| activity_change | 变快/变慢对称，慢频谱背景可缺失；保留快照更新而非逐笔订单强度的命名 |
| cross_scale_divergence | book与price子类型分别输出；touch/broad同时改变空间和窗口，不能只解释成深度效应；当前price仅3s/5m，不冒称15/30m |

恢复父事件选择最近一个未解决、未过期的同profile收缩，关联不可跨gap/session/split。超时是expired_unresolved，不是成功恢复。权威规则只给确认但未逐项写明复合细节时，首增量在本SPEC的工程解释基础上用表格固定适配及端点测试；不改业务门槛，新增实质业务取舍才需要回到用户确认。

为使独立实施可继续，以下适配解释作为本方案的工程约定：近期trigger窗口采用闭区间[t-window,t]；current valid只证明当前必需原值及其路径质量合法，不额外增加未确认的幅度门槛。基础事件经历gap/reset后其旧trigger不再支持当前确认。active CUSUM按基础因果状态重建，suspended时不作为可判定的持续证据。

每网格有效性依赖该profile/subtype实际使用的必需字段；源文件中另一profile才使用的字段缺产物仍按声明预检，但其当前行不参与本predicate，不能因无关行级NA中断。原值压力/背离规则不要求已有Robust Z baseline；只有依赖基础异常或恢复参照的规则才等待相应证据。把这两种预热分别报告，不能用全局warmup遮掉合法原值条件。

## 6. 公共状态机、ID与输出契约

predicate必须三值：TRUE/FALSE/UNAVAILABLE。首真记candidate_start；所有网格连续合法为真，经过规定时长才确认。3s/1s需4点，3m/10s需19点。confirmed_time作为事件起点，candidate另存。

同向持续只更新一段；自然结束需连续false达到profile结束时长，记录实际结束确认时刻与first_false_time。有效反向立即终结旧方向并启动新候选，新候选仍需完整确认。invalid取消计时、开放段右删失，不能当false。结束后重新武装，不再添加未确认cooldown。

零时长价格冲击例外依已确认基础episode起始发布；真实grid时间、基础触发时间、证据可用时间分别保存。

### 必交产物

| 产物 | 粒度与内容 |
|---|---|
| CompositeManifest | 完整有效配置、规则/输入/代码hash、预热起点、可选关联、版本与资源记录 |
| CompositeDecisionTable | 每网格/规则/子类型/方向的三值条件、status、支持item、确认计时及当时可知状态 |
| CompositeTriggerTable | 每新确认或后续持续确认一次；稳定ID、成员和父引用 |
| CompositeEpisodeTable | 逻辑事件段、自然结束/删失/承接、边界证据；最终摘要仅供事后使用 |
| CompositeEvidenceTable | 可解析的成员表，原值/score/trigger/父baseline引用；避免巨大JSON成员列表 |
| CompositeQualityReport | 每规则有效/预热/无效、候选/新确认/承接、自然结束/删失、证据组贡献及重叠 |
| checkpoint | 状态、游标、父参照、pending确认、去重键、输出提交边界和身份 |

首增量冻结Arrow类型、必填/nullability、主外键、空表schema及错误映射。不同方向采用独立逻辑键，单个网格不得产生非法重复主键。

ID由规则版本/profile、基础输入逻辑身份、合约/session/split、类型/子类型/方向与逻辑起点确定；不依赖输出文件路径、chunk大小或纯发布scope起止。数值与浮点容差冻结，时间、ID、状态要求精确一致。可选Step7注释不改变基础事件ID，但产物身份包含注释输入。

可复用现有错误体系，明确新增配置非法、输入冲突/缺失、覆盖不足、产物hash错误、checkpoint身份不符、资源超限、规则不支持等稳定code。不能捕获异常后返回伪成功空结果。

### 时间、统计和删失

event_time/confirmation是证据判定时间；known availability下detected_time不早于所有依赖可用。unknown时派生时间保留null及原因。confidence默认null，不把Z或证据个数当概率。

scope前已确认段输出left_truncated承接，保留ID和可解析边界证据，不重发scope前trigger。scope/session/gap中断的段end_time/duration为空，另存censor_time、last_valid及observed_duration。自然完成分布排除删失与左截断。率分母使用明确的可判定交易时长，不用季度墙钟小时；同一事件多个证据不计多次。

## 7. 持久化、幂等、checkpoint与资源

- 相同规则/输入/配置/代码身份重复执行返回既有健康产物；先验证hash，不覆盖旧产物。改输入或规则产生新身份。
- 复用ArtifactStore事务/manifest验证及持久化receipt模式，定义publish/DB commit/checkpoint边界；故障恢复不重复trigger或producer。
- checkpoint包含最后已消费证据游标、已发布序号、候选、活动段、first_false、父参照及有效期、基础episode状态、unknown依赖传播。错误身份明确拒绝。
- 有界按时间/分区/列流式读取，不一次读全季度score/episode到Python list。证据表分批持久化，开放状态/近期窗口与长期证据分开。
- 同一Run执行锁防并发重复，队列重复提交不产生第二个worker任务。不要把“RPC幂等”和“数值重放等价”混成一次检查。
- 资源预算超限产出明确失败与可恢复进度，不静默抽样、丢规则或只处理部分合约后宣称完成。

## 8. 后台owner与持久化队列接入

当前队列不是通用detector队列：`runs.submit`只接受Step3–5 request，enqueue要求已有research Run，worker硬编码调用service.execute_run。**禁止把composite Run塞进旧队列后仍走Step3–5执行器。**

类型创建入口建议为`composites.validate/submit`及对应CLI；执行、恢复和查询复用共享`runs.execute/resume/get/list`的受控类型路由。若保留composites便捷别名，只能转发同一Run与队列，不创建第二份状态。validate不创建任务；submit冻结输入及新Run后再显式execute入队，不能只保存配置就自动计算。

持久任务类型必须可恢复，复用[基础Event Run调度规格](../event_run_scheduling/SPEC.md)的typed dispatch契约，在feature/event基础上扩展composite。共享基础尚未实现时，组合核心和独立直接运行可先交付，但后台集成状态须明确未完成；不得偷偷改成另一套队列。若采用队列表新增task_kind列，使用新的versioned migration，旧行默认feature，不改旧迁移checksum。根据Run manifest/明确字段验证任务kind与执行器一致，不能接受客户端任意模块路径。

修改enqueue的合法性验证以接纳已注册、已授权的composite Run；保持run_id唯一及QUEUED/RUNNING重复请求返回already_queued=true。claim/finish/recover不得丢task_kind；worker按受控kind路由，并保留现有并发上限。owner启动恢复不能让Step3–5 recover误处理composite图，也不能自动执行仅注册但未入队任务。

提交接口支持固定request_key：相同key与相同内容返回同一Run；同key不同内容明确冲突。建议在状态投影中同时返回dispatch状态、stage状态、last_progress_at及真实进度摘要，避免再次出现正在计算但列表NOT_STARTED的误导；查询需有界，不返回整个季度work图才得到一个状态。

部署开发验证均在独立owner/Registry。不得为本轮开发重启主服务或打断两个长任务。若部署需要生产迁移/重启，先完成代码、测试、迁移/回滚文档，再单独报告具体部署动作；本任务完成可先以独立后台owner证明不依赖Codex。


## 9. 规范性完成边界

本规格要求七类规则、两个profile、持久化与幂等恢复、共享后台调度及可选Step7注释的约定行为。算法、队列和真实集成应分别报告；后台依赖未交付不能声称整模块完成。验收逐项以[VERIFY.md](VERIFY.md)为准，真实缺输入时如实记录。

本文件仅定义行为。部署主服务、运行全量季度和研究预测收益均不因本SPEC自动获得授权。
