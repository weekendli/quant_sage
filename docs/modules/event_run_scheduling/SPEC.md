# 基础 Event Run 接入现有调度框架

规格版本：`event_run_scheduling_v1`。状态：**独立待实现规格；当前没有接入或部署声明**。

## 1. 目标与边界

将现有Step06基础事件运行接入当前ResearchService owner、持久化dispatch queue和worker池，使基础Event Run支持注册、排队、独立后台执行、进度查询、幂等及故障恢复。关闭Codex或提交客户端后，任务由owner继续运行。

复用现有`event_engine_v1`：因果采样、Robust Z/MAD、CUSUM、discrete change、trigger/episode、质量和checkpoint语义不变。持仓周期仅通过所选配置体现，本规格不定义新交易信号。

仅实现`feature`与`event`两种实际路由；保留可扩展结构，不要求先实现composite/regime调度，不创建它们的空执行器。七类组合规则、Step7训练、联合预测模型、未来收益标签、Web页面和交易执行均不属于本轮。

与 [组合执行器规格](../composite_events/SPEC.md) 独立：可以先完成本规格，为后续Composite Run提供已完成的基础事件产物。不能以组合模块未完成为理由阻塞Event Run队列接入。

## 2. 已有能力与缺口

| 已有实现 | 需要改变的接缝 |
|---|---|
| `detectors/runtime.py::run_event_detector`可直接创建`run_event_*`并发布产物 | 分离无数值执行的准备/注册，与已冻结输入的实际执行 |
| 当前`runs.submit`解析Step3–5 RunRequest | 为event增加独立严格提交契约；不向旧allowed_steps硬塞6 |
| `enqueue_research_run`按run_id去重，但要求research_study_id非空 | 验证允许的Run类型、执行授权及事件身份，而非伪装feature Run |
| worker统一调用`ResearchService.execute_run` | 按持久化task_kind调用相应执行器 |
| queue已有QUEUED/RUNNING/DONE/FAILED、attempt和重启恢复 | 迁移兼容任务类型；恢复/完成不能丢类型或误标成功 |
| Step06有manifest、hash、checkpoint及发布恢复 | 不在注册/校验时执行算法；worker只消费提交时冻结输入 |

源码入口：`research/rpc.py`、`research/service.py`、`research/planner.py`、`research/execution.py`、`research/detectors/common.py`、`research/detectors/events.py`、`research/detectors/runtime.py`、`core/registry.py`、`core/artifacts.py`、`research_cli.py`。

实施前阅读 [代理约束](../../AGENTS.md)、[公共契约](../../COMMON_CONTRACTS.md)、Step06 [SPEC](../../steps/06_event_detector/SPEC.md)、[IMPLEMENT](../../steps/06_event_detector/IMPLEMENT.md)、[VERIFY](../../steps/06_event_detector/VERIFY.md) 和 [RESULTS](../../steps/06_event_detector/RESULTS.md)。修改机器或服务前先读`/home/jianl/ops/AGENTS.md`。

## 3. 使用流程

```text
event_engine_v1配置
    ↓ validate：解析、依赖/覆盖/hash预检，无算法执行
    ↓ submit：冻结具体输入并注册确定身份的Event Run，不入队
    ↓ runs.execute：幂等写入持久队列，立即返回
    ↓ owner按task_kind=event领取
    ↓ 校验冻结输入、恢复或运行Step06
    ↓ 原有事件产物＋终态＋进度
```

submit与execute分开，防止仅保存配置就开始计算。客户端断开不撤销已提交的Run或已提交的dispatch意图；必须可用同request_key重试并取得同一身份。

### 首版依赖策略

不实现自动等待上游、自动补算或全局DAG调度。submit要求**所选scope内的实际输入结果已经完整发布且健康**；不足返回`DEPENDENCY_NOT_READY`或具体缺失/冲突错误，不创建可执行Run，不占用worker反复等待。上游齐备后可用原提交请求重试。

判断依据是冻结的选中结果及分区覆盖，而非只看父Run整体状态。未选项缺失、父Run整体PARTIAL不自动阻塞合法已完成子集；相反，父Run COMPLETE也不能替代所选item/session产物验证。

本策略意味着当前12个输入run清单不是自动依赖队列；不得在后台默默把尚缺结果的配置缩成已有结果子集。未来如需依赖等待，可另增规格，不改变本轮语义。

## 4. 请求、身份与冻结输入

### 4.1 独立提交请求

新增`event_run_request_v1`，不复用Step3–5的计算请求schema。至少包含：

| 字段 | 契约 |
|---|---|
| schema_version | event_run_request_v1 |
| event_config | 完整event_engine_v1对象；提交服务端解析并展开缺省值 |
| request_key | 调用方固定幂等键，长度/格式有界 |
| created_by | 现有actor结构 |
| execution_context | 明确source/split/scope的事件执行依据；可关联原Study，但不伪造其allowed_steps |
| runtime_options | 受控资源参数，例如score_batch_rows；不得接收任意代码路径 |

若接受config_ref，必须是uri/content_hash并在submit时读取冻结内容；不得保存一个可编辑YAML路径让worker稍后重新读取。event_config与config_ref二选一，拒绝未知字段和冲突表达。

事件执行授权沿用source/split的合法数据范围并记录独立执行上下文。原Study只允许3/4/5时，不直接修改旧Study/split/hash、不通过旧RunRequest绕过限制。所需扩展使用新增不可变授权绑定，或已有契约认可的等价独立执行记录；若没有合法依据则明确报错。此处不新增每次运行的人为审批要求。

### 4.2 统一确定性准备能力

提取可复用的prepare路径，完成配置解析、split验证、所选FeatureResult解析、scope覆盖、输入hash和event identity计算；不生成scores，不开始stage。

submit持久化以下内容：

- 规范化事件配置及config_hash、event identity和确定性`run_event_*`/stage身份。
- FeatureSet ref/hash、具体Feature定义/version/hash、选中item/output、单位与输入列表。
- 实际value/audit refs及hash、schema、源scope/quality及未知availability标记。
- scope前合法回放边界、split/授权绑定、算法/运行兼容版本与受控runtime参数。

调度层与直接运行路径必须共用身份计算函数，不维护两套近似run_id算法。已有相同身份的健康已完成Event Run应复用；不得为了入队而复制为新Run或创建假FeatureResult。

代码兼容版本须显式核对。当前identity与code_revision的覆盖关系需在首增量审计并测试：不兼容实现不能仅因config/input hash相同就读旧缓存，更不能覆盖相同ID。若身份版本需扩展，保留历史可读性，使用新版本身份，不能静默重写旧Run。

### 4.3 Worker不能重新选择输入

worker使用持久化的FrozenEventInputs，并复验其文件/hash/权限；不能重新按input_run_refs挑当前最新结果。排队期间原Run新增结果或audit发布，不改变已提交Event Run；需要消费新快照时提交新身份。

输入被删除、hash改变或授权失效时失败并记录原因，不自动换结果、不覆盖旧事件。运行中/恢复也遵守同一冻结身份。

## 5. RPC与CLI

建议新增独立的类型创建入口，其命名可按repo风格微调，语义必须保留：

| 接口 | 行为 |
|---|---|
| `events.validate` | 解析、预检、预计身份/覆盖/资源摘要；不注册、不入队、不运行 |
| `events.submit` | 注册或复用冻结Event Run；不运行 |
| `runs.execute` | 根据持久化kind幂等入队；event不能走feature执行器 |
| `runs.resume` | 对失败/中断Event Run按原身份恢复；队列重复请求去重 |
| `runs.get` | 支持event的有界状态/产物投影；feature原响应兼容 |
| `runs.list` | 显式task_kind过滤；默认保留原feature列表行为，新客户端选择event/all |
| `owner.status` | 原active_runs兼容，新增有界按kind的状态摘要 |

必要时增加`events.get/list`作为便捷别名，但不能再建立第二份Run真相或独立队列。响应含task_kind、run_id、request/config/identity hash、是否复用、dispatch_status和错误code。返回RPC成功不等于计算完成。

CLI提供对应入口，通过owner RPC工作，不在CLI进程打开主Registry直接计算。原`detector event`直连CLI对独立库保留可用；已有主owner持有库时，报清楚应使用后台接口，不能绕过writer锁或自动停止服务。

保留请求大小、白名单、分页、超时和same-UID约束；不提供任意SQL、import/eval或任意函数调用能力。预检的hash扫描本身也有成本，需有界且不长时间占用数据库owner线程；不能以网络超时导致未记录的半提交。

## 6. 持久化队列与迁移

在现有`research_dispatch_queue`上增加必要的受控任务类型信息，例如`task_kind`，首版只接收feature/event。使用新versioned migration，原行默认feature，不修改历史迁移及checksum。

实施开始时先检查组合模块或其他分支是否已交付同类typed dispatch；已有则扩展同一契约和迁移链，不创建平行队列、不重复添加同名字段，也不把尚未实现的kind宣称可执行。共享Registry/RPC修改需在同一工作树中协调，避免两个独立任务覆盖迁移编号。

task_kind从已注册Run身份验证/推导并持久化，不信任调用方任意指定。未知kind、kind与Run不一致、未知Run拒绝入队。不得通过填入虚假的research_study_id让event冒充feature。

原run_id主键及原队列容量/调度顺序/worker总并发上限保持兼容，两个类型共用容量。claim在事务内领取，返回包含kind的受控任务描述或等价身份；finish/recover均保留类型。不要在同一owner内再起一套event并发池突破总限制。

worker按kind路由：feature调用既有执行链，event调用冻结上下文的Step06 runtime。event排队不重算features，也不隐式排队Step7/组合事件。

### 幂等规则

- 同request_key＋同规范请求：返回同Run；同key不同内容：明确冲突。request_key的命名空间须包含类型及合法调用上下文。
- 不同request_key但相同event身份：可关联同一Run，不能产生第二套相同计算。
- QUEUED/RUNNING重复execute/resume：already_queued=true，不新增dispatch或worker。
- 已完成且产物健康：返回completed/reused，不重算、不重排；已完成但产物损坏：明确健康错误及可恢复政策，不伪称复用成功。
- 失败后显式resume可增加dispatch attempt；算法stage attempt是否增加由原恢复语义决定。区分dispatch次数和数值计算次数。
- 不自动无限重试失败任务；进程崩溃留下的RUNNING意图可在owner启动恢复为待领取，但不能重复发布已提交产物。

## 7. 生命周期与状态查询

Run状态、dispatch状态和stage状态分开记录，统一查询给出明确组合：

| 场景 | Run解释 | Dispatch |
|---|---|---|
| 仅submit | REGISTERED/尚未调度 | 无 |
| execute后等待 | QUEUED | QUEUED |
| worker领取并执行 | RUNNING/RECOVERING | RUNNING |
| 产物提交成功 | COMPLETE | DONE |
| 不可恢复输入或计算异常 | FAILED/BLOCKED及稳定reason | FAILED或明确终态 |

名称可映射现有枚举，但语义不能混淆。不得在未执行的submit阶段显示RUNNING，或worker执行/已发布大量产物时仍单独显示NOT_STARTED。

状态至少包含task_kind、registered/queued/started/finished时间、last_progress_at、dispatch attempt、stage attempt、阶段/分组进度、checkpoint引用、错误、产物引用和健康检查时间。查询必须有界；不能先加载整个季度work图才返回一个状态。

按已有可确定的处理网格/分组计数报告进度；未知总量明确unknown，不伪造百分比或ETA。空事件表也可COMPLETE，但所有输入不可判定的质量结果应清晰呈现，不能把任务完成解释为模型/策略有效。

finish队列之前必须确认runtime终态及产物提交；不能仅因函数没有抛异常就把失败结果标DONE。未来扩展类型也须遵守。

## 8. 锁、幂等发布与故障恢复

同一Event Run在队列路径与直接运行路径共享同一执行锁/身份检查，防止不同入口并发产生两个producer。Registry仍由一个owner管理，worker不能各自再打开主库writer。

submit注册、request_key绑定以及FrozenEventInputs存储要求事务一致；断开/重试不产生无对应请求的重复Run。execute接受意图必须先持久化再返回。

复用现有ArtifactStore、事件manifest、checkpoint与发布恢复，但需明确worker可恢复入口。owner启动时按类型协调恢复：不能调用Step3–5 receipt恢复去解释event图，也不能因仅注册未排队就在启动时执行事件。

checkpoint身份包含冻结配置、输入/审计、代码兼容版本及发布边界。恢复拒绝不匹配身份。已发布未提交DB、已提交DB未更新dispatch、checkpoint落后/领先等窗口均须幂等；旧事件、trigger/episode IDs与上游结果不能被覆盖。

改变排队批次、score_batch_rows或网络连接，不改变逻辑事件；若某资源参数确实影响语义则必须进入身份并明确声明。普通chunk、文件边界不重置事件状态，scope裁剪/承接仍遵守Step06既有契约。

## 9. 配置目录与依赖预检的应用

当前 [events配置目录](../../../configs/research/treasury_2025_q1/events/README.md) 中四组原始YAML、holding_1h及多日策略日内监控YAML，均可作为event提交入口的输入配置类型。每份配置产生独立确定身份的Event Run；资源需要时调用方先拆分合法scope再提交，不能worker内部静默抽样或只计算已有分区。

以下文件不能作为event提交：组合规则proposed/recommended/frozen JSON、确认记录、配置manifest，以及多日跨日规则草案。服务应给出明确schema/type错误，不能把JSON后缀都当可执行配置。

preflight按真实cohort上市/到期/末日session范围核对所选覆盖。配置中列出12个run不会自动证明12个run结果齐备。原始源available_time未知时继续research_only，派生detected_time保持null；调度服务的真实started_at不是市场事件的历史detected_time。

## 10. 实施拆分与交付

1. **准备与注册契约**：提取共享event准备/身份能力，冻结输入，定义请求/响应及错误；保持原直接运行测试通过。
2. **存储与队列类型**：新迁移、Run类型/授权验证、幂等提交/入队，feature旧数据兼容。
3. **worker与恢复**：event路由、同Run锁、终态提交、owner启动恢复、客户端退出继续执行。
4. **RPC/CLI与状态**：有界状态投影、类型过滤、进度及错误；提交与执行分离。
5. **集成验证与文档**：独立owner、小型真实输入、迁移/回滚说明、精确命令和结果。

不预先实现自动依赖等待、通用DAG编排、取消/暂停新协议、Web页面、composite/regime队列路由；保留原功能，不新增无验收空壳。实现时与组合方案共用受控调度契约，避免以后各建一套队列。

## 11. 验收矩阵

以下是待创建并运行的验证，不代表已有测试通过。

| 编号 | 场景 | 通过标准 |
|---|---|---|
| V01 | 合法event YAML、非法schema/参数/规则JSON | 合法解析；非法明确拒绝，无数值执行副作用 |
| V02 | validate/submit分离 | validate无Run/queue/score；submit仅注册冻结上下文 |
| V03 | 缺所选分区、冲突结果、未知availability | 明确预检原因；PARTIAL合法子集可用；假设标记不丢 |
| V04 | 父Run COMPLETE但所选结果不完整 | 拒绝，不静默缩scope或跳分区 |
| V05 | 排队后上游新增结果/audit | worker仍消费原快照；新快照需新身份 |
| V06 | 排队后旧payload删除/hash改变 | 明确失败，不改选其他结果 |
| I01 | 同key同请求、同key不同请求 | 同Run返回／冲突，无重复注册 |
| I02 | 不同key同event身份、重复execute/resume | 同逻辑Run；一个队列项/锁/producer |
| I03 | 直接入口与后台入口并发 | 共用锁；不得同Run并行数值执行 |
| I04 | COMPLETE健康及损坏产物 | 健康复用，损坏明确失败；不无条件重排 |
| Q01 | feature与event同时排队 | 正确执行器、总并发和容量不变，无类型误路由 |
| Q02 | 未知kind、伪造study、kind不匹配 | 入队前拒绝，旧feature接口保持可用 |
| Q03 | 客户端在submit/execute响应前后断开 | 已提交操作可幂等找回；owner任务继续 |
| Q04 | 仅注册后owner重启 | 不自动执行未入队Run |
| Q05 | RUNNING时独立owner被kill并重启 | 持久意图及checkpoint恢复，输入与ID不漂移 |
| Q06 | 算法返回非成功终态但无异常 | 队列不误标DONE |
| R01 | publish前后、DB commit前后、dispatch finish前崩溃 | 无重复score/trigger/episode/producer，引用一致 |
| R02 | checkpoint身份错、配置/代码版本改变 | 拒绝错误恢复或创建新版本，不覆盖旧事件 |
| R03 | chunk/score batch改变 | 与直接执行的同配置冻结输入产生相同逻辑结果 |
| S01 | 仅注册/排队/执行/完成/失败 | 查询状态及时一致，无运行中伪NOT_STARTED |
| S02 | 大量stage及并行查询 | get/list有界、分页/超时有效，不阻塞worker长时间 |
| M01 | 旧schema/feature queue迁移 | 原行kind=feature，历史Run/缓存/队列可恢复 |
| M02 | 既有事件Run历史兼容 | 精确身份复用或明确不兼容原因，不造假新输入 |
| A01 | 合成完整、无信号、全无效输入 | 通过真实序列化产物断言；合法空结果不造事件 |
| A02 | 真实小范围结果 | refs/hash真实，先直接基线再后台比较，标记研究回放限制 |

算法测试复用并回归既有Step06边界：方向、MAD零、gap、scope预热/承接、已知/未知availability、固定audit下未来值不变性。队列接入不能改变这些科学语义。

所有kill、迁移、锁竞争与socket测试在独立临时Registry/owner完成，不能对主服务做故障注入。

## 12. 实际验证与完成报告

建议新增`tests/test_event_run_scheduling.py`及需要的序列化fixtures，测试名可按项目调整。最低验证命令目标：

```bash
python -m pytest -q tests/test_event_run_scheduling.py
python -m pytest -q tests/test_event_detector.py tests/test_research_owner_rpc.py \
  tests/test_research_execution.py tests/test_registry_duckdb.py
```

新增测试文件与RPC/CLI尚未实现；以上是未来验收命令。实现后给出实际validate/submit/execute/status/resume命令及回执，不能把模板当已执行结果。按修改范围运行Ruff、git diff --check及必要回归。

真实集成优先使用已有、健康且所选覆盖齐备的小scope。记录具体配置/hash、value/audit refs、Event Run/stage/dispatch身份、产物hash、进度、资源及跳过原因。不要求有非空事件，不宣称阈值校准或预测能力。若缺合法基础输入，完成独立fixture验证并如实报告真实集成尚缺，不能虚构成功。

交付代码、schema迁移、测试、可执行小配置、使用与部署/回滚说明，以及本目录`RESULTS.md`。状态更新单列“Event Run调度扩展”，不改写原Step06完成历史；只有所有必需验收实跑通过才标完成。

生产部署不包含在开发测试中：先完成独立验证及审阅，再按机器ops规范安排迁移/重启；不得为了交付本规格中断正在执行的长任务。本轮文档没有授权自动部署主owner。

## 13. 可独立派发的实施任务

> 按 `docs/modules/event_run_scheduling/SPEC.md` 实现基础Event Run接入现有ResearchService调度框架。先读机器ops和项目指令。复用event_engine_v1及共享确定性prepare/identity，提交时冻结具体value/audit输入，注册与入队分离；扩展持久化task_kind和受控worker路由，保持feature任务、旧schema、直接事件入口兼容。实现RPC/CLI、有界真实状态、幂等/锁/发布恢复和后台owner独立运行。首版缺依赖明确拒绝，不自动补算或等待DAG；不实现组合/趋势调度、未来标签或Web页面。按验收矩阵使用独立临时Registry/owner测试重复提交、断连、kill恢复、输入漂移、迁移和真实小集成；不得重启主服务或打断长任务。交付实际代码、测试、使用说明和RESULTS，记录精确命令/结果/hash/限制，不只重复写计划，不虚构完成。

本文件为独立规格；本次仅创建文档，没有启动实施或修改任何任务队列。
