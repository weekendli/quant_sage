# Scheduler WebUI：接口与实施 Spec v1

状态：**已实现并通过源码/隔离验收；未部署**。MUST/不得为验收要求。[PRD](PRD.md) 定义产品范围，[技术方案](TECHNICAL_PLAN.md) 定义集成边界，[RESULTS](RESULTS.md) 记录实际证据。本文件是 S01–S04 共用契约；各 spec 不得重新解释字段。

## 1. 对象与状态

任务键为 run_id，一行一个逻辑 Run，dispatch 为该 Run 的最新记录或 null。保留 `task_kind`、`run_status`、`dispatch_status`、`stage_status`、owner 活动证据，不以一个颜色抹平原始状态。

`dispatch_status` 允许 NOT_QUEUED / QUEUED / RUNNING / DONE / FAILED / UNKNOWN；NOT_QUEUED 是无记录的投影，不写回队列。未知持久值返回 UNKNOWN 和 raw_dispatch_status。孤立 queue 行必须可见，`run_status=null`、`integrity_warnings=[RUN_MISSING]`；kind 不一致标 KIND_MISMATCH，不用任一方悄悄覆盖。

视图谓词：all 全集合；running=RUNNING；queued=QUEUED；not_queued=无 queue 行；terminal=DONE 或 FAILED。Run 本身可 COMPLETE 但未入队，或 PARTIAL 配 dispatch DONE；这些组合原样显示。owner active 不属于上述 SQL 视图谓词。

## 2. 新增只读 RPC（实施目标）

保持 research_rpc_v1 envelope 与显式 allowlist。未知参数一律拒绝，不提供任意方法转发。

| method | 参数 | data |
|---|---|---|
| scheduler.summary | 无 | scheduler_summary_v1 |
| scheduler.tasks.list | view、task_kind、dispatch_status、run_status、run_id、run_id_prefix、created_from、created_to、limit、cursor | scheduler_task_page_v1 |
| scheduler.tasks.get | run_id 必填 | scheduler_task_detail_v1 |
| scheduler.tasks.stages | run_id 必填、limit、cursor | scheduler_stage_page_v1 |
| scheduler.tasks.refs | run_id、section=inputs/artifacts 必填、limit、cursor | scheduler_ref_page_v1 |

所有 ID 非空、有长度上限；run_id 与 run_id_prefix 互斥，前缀为 literal startswith，不接受 SQL 通配语义。task_kind 为 feature/event/composite/phenomenon/all，默认 all。view 默认 all；dispatch_status 仅接受既定枚举，run_status 仅接受当前仓库枚举，未知值报错；相互矛盾的合法过滤返回空页。时间为带时区 ISO8601，创建时间区间 `[created_from,created_to)`，from≥to 拒绝。无时间的异常行仅在没有创建时间过滤时出现，避免把 requested_at 冒充真实创建时间。

limit 默认 50，范围 1..100；cursor 绑定接口、section、run_id、规范筛选、limit、排序。阶段默认 registry_order/stage_run_id 升序；refs 按登记顺序和稳定 ref 身份排序，重复引用返回其角色关系，不以路径去重掉不同输入。

page：`{schema_version,items,next_cursor,truncated,queried_at,matched_count}`；matched_count 是当前过滤完整集合计数（不是 items 长度）。truncated 等价于存在后续页。时间为 UTC，未知为 null。单次 list 内计数和 items 同一 DB 快照；跨页实时变化不保证固定集合。

summary：`{schema_version,queried_at,task_counts,dispatch_counts,kind_counts,owner}`。

- task_counts 至少 total/not_queued/unknown/orphaned；dispatch_counts queued/running/done/failed 缺项补 0，各 kind 同结构。
- total 为统一任务集合，orphaned 是子集；NOT_QUEUED + 四种已知 dispatch + UNKNOWN 必须等于 total。
- owner：connected、owner_sampled_at、execution_workers、active_count、active_tasks（有界）、dispatch_capacity、capacity_used、recovery（phase、各既有计数/complete/error 的白名单投影）。capacity_used=queued+running，owner 活动数不得替代它。
- active_tasks 采样与 DB 不同，记录 consistency_note，不强行与 running 计数相等。

TaskSummary：

```text
run_id, task_kind, raw_task_kind, run_status, dispatch_status,
raw_dispatch_status, created_at, dispatch_requested_at,
dispatch_updated_at, dispatch_attempt, queue_position,
stage_summary|null, integrity_warnings[]
```

dispatch_attempt 无记录为 null，有记录未 claim 为 0；queue_position 只在 queued 视图计算并返回全局位置，其他视图为 null。summary 不包含完整 graph、execution_json、request、配置、错误堆栈或文件正文。

TaskDetail 包含 summary、queried_at，另加以下对象；大数组用上述分页接口，不内嵌：

| 字段 | 契约 |
|---|---|
| context | Study ID/revision、FeatureSet ref、source refs 摘要、split ref、scope；各自标来源，缺失 null；引用集合只返回计数/有限摘要并标截断 |
| configuration | schema_version、config/request/identity hashes、固定白名单配置摘要与 ref；不返回任意路径正文/敏感字段 |
| execution | owner_sampled_at、active_in_owner、current_stage 摘要、stage_attempt；active 是采样证据 |
| times | created_at、dispatch_requested_at、dispatch_updated_at、started_at、finished_at，各项附 source；无可信证据为 null |
| progress | completed、total、unit、percent、phase、metrics、source、sampled_at、last_progress_at、warnings；metrics 是受控、有界、可带单位的计数 |
| errors | dispatch/run/stage 的当前错误白名单摘要；每条 code/message/source/observed_at，unknown 保留 null；单条 message ≤ 4 KiB，超限标 truncated |
| references | inputs_count/artifacts_count/stages_count（可 unknown）、section 查询入口；artifacts_health=unverified 或既有证据+checked_at，不做新验证 |
| warnings | 类型/状态不一致、进度不可读/较旧、上下文截断等稳定 code 与可读解释 |

percent 仅 completed、total 为同范围同单位且 total>0、0≤completed≤total 时计算；合法零工作完成显示“无工作项”，不做 0/0。处理行数、发现事件数、产物数不能当同一进度分母。缺总量时 percent=null；无可靠 progress 时间时 last_progress_at=null，禁止取 dispatch.updated_at 补齐。

stage 行最少 stage_run_id、name、status、attempt、started_at/finished_at 及来源、有限 metrics/error 摘要；ref 行最少 role、ref/id、schema/hash（存在时）、来源身份、已登记健康证据。所有 field mask 在服务端固定，不能由浏览器请求任意字段或路径。

## 3. HTTP 与 Reader

| HTTP GET | reader 方法 | RPC |
|---|---|---|
| /scheduler | scheduler_summary + scheduler_tasks | summary + list，页面 |
| /scheduler/tasks/{run_id} | scheduler_task | get，页面 |
| /api/scheduler/summary | scheduler_summary | summary |
| /api/scheduler/tasks | scheduler_tasks | list |
| /api/scheduler/tasks/{run_id} | scheduler_task | get |
| /api/scheduler/tasks/{run_id}/stages | scheduler_stages | stages |
| /api/scheduler/tasks/{run_id}/refs | scheduler_refs | refs |

API 使用现有 `api_envelope`，内部 data 的 schema_version 保留；HTTP meta 含 request_id，错误沿用现有 envelope。页面额外允许 tz=utc/shanghai；API 参数与 RPC 对齐，不接受 database/socket/path/SQL。非 JS 用户通过 detail 页的 `section=stages|inputs|artifacts`、section_cursor、section_limit 查看所选一页，由页面映射为固定 RPC；不把这些展示参数透传到 get。

新增标准错误：SCHEDULER_UNSUPPORTED→501、SCHEDULER_TASK_NOT_FOUND→404、INVALID_CURSOR→422、QUERY_BUDGET_EXCEEDED→422；复用 INVALID_REQUEST→422、OWNER_UNAVAILABLE→503、REQUEST_TIMEOUT→504。超限提示缩小范围或分页，不返回假空页；旧 owner 只有明确 unknown method 才映射 UNSUPPORTED，不能吞掉真实内部错误。局部 checkpoint/引用问题是 warnings，不阻塞基本明细；get 未找到 Run 但有 orphan queue 行时返回异常明细。

## 4. 拆分与依赖

| Spec | 交付 | 前置 | 对应需求 |
|---|---|---|---|
| [S01](specs/S01_QUERY.md) | owner 只读 summary/list、统一集合、SQL 筛选分页及类型兼容 | 本契约 | R01–R06 |
| [S02](specs/S02_DETAIL.md) | 有界 detail/stages/refs、进度/错误/来源 | S01 | R07–R08 |
| [S03](specs/S03_WEBUI.md) | Reader/HTTP/导航/总览列表/详情/旧页链接 | S01、S02 | R01–R08、R10 |
| [S04](specs/S04_REFRESH_AND_ACCEPTANCE.md) | 轮询与异常交互、全链路验收、打包和使用文档 | S03 | R09 及全部回归 |

首版不修改调度领取、入队/恢复或算法语义，不新增数据库真相。本设计只读预算不应影响已有 worker 正确性。每个增量交付对应测试及实际证据，不能以“界面可打开”代替查询正确性。

## 5. 最终完成条件

- 全部 specs 中验收项有测试名/命令/结果或明确未完成原因；有未通过必需项不得标 COMPLETE。
- 所有新 GET/轮询前后 Run/queue/stages/request 及 artifact 内容不变；不访问任意路径，不启动计算，独立 socket 集成证明使用 owner。
- 10,000 Runs、30,000 stages 的预算目标实际测量；四类、分页、重复/孤立身份、状态变化、部分失败、空集合均覆盖。
- 主要页面无 JS 仍可浏览，桌面/移动导航可到达，时区/深链接/错误/过期状态可复现；wheel 中模板/static 可用。
- 真实已有 Registry 只读验收记录具体 run_id/kind/范围与观察时间，现场没有四类时如实写明，以 fixture 补覆盖，不提交新任务制造证据。
- 更新本目录 RESULTS.md（实施时新建）、WebUI 使用说明及独立模块状态，不改写原算法阶段验收历史。主服务迁移/重启/部署单独安排。
