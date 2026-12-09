# S01：统一任务查询与调度概览

状态：**COMPLETE（源码/隔离验收）**；前置：阅读 [共用接口契约](../SPEC.md)、[技术方案](../TECHNICAL_PLAN.md)、根及 docs/AGENTS.md、机器 ops 约束。实际证据见 [RESULTS](../RESULTS.md)。

## 目标与文件

交付 `scheduler.summary`、`scheduler.tasks.list`。改动限于新 scheduler_queries.py、Registry 有界读取、service 委托、RPC allowlist 和对应测试。保留当前 runs.list/owner.status 响应兼容，不要求页面完成。

## 实现要求

1. 建立统一任务身份查询：已登记、四类可识别研究 Runs 与 queue 关联；孤立 queue 行可见。按 run_id 去重。同 Study 关联的 event/composite/phenomenon 不得重复归入 feature。受损类型保留 raw 值和 warning，不使整个列表失败。
2. 共用类型/过滤规则产生数据与 count 查询。SQL 参数化；前缀按字面意义匹配；筛选、排序、limit+1 和 keyset 分页在 owner 数据库内完成。不得用 list_task_runs 全量取回再排序筛选，也不得每行调用 get_run。
3. 按 SPEC 返回全局 summary 与过滤 matched_count。总数口径包括未入队 Run，不把 dispatch_counts 相加当作所有已登记任务总数。kind unknown 计入总数并独立分组。
4. 队列位置先按全部 QUEUED 记录计算，再做视图/类型筛选；与 claim_research_tasks 顺序一致。RUNNING 不占队列位置，但占现有 dispatch 容量。
5. 基础字段只能做标量/JSON 子字段投影。不重建执行图、不加载全量 execution_json、不读取 checkpoint/artifacts。stage_summary 仅使用廉价已有摘要，否则 null。
6. owner 采样提供 active_count/tasks 与 recovery 白名单，不泄露数据库/socket 绝对路径、uid 等无产品需要的字段。锁的顺序不得与 scheduler 的 inflight/Registry 锁形成反向等待；可先复制内存快照、释放锁后查询数据库。
7. cursor 进行大小、结构、版本、过滤绑定验证，拒绝畸形及不匹配请求。cursor 不执行 SQL、不包含客户端指定 SQL 字段。实时状态更新不提供跨页快照保证。
8. 复用现有访问线程及预算；查询不修改 Run、dispatch、attempt 或 recovery cursor。新查询错误使用 SPEC 的稳定 code。

## 验收矩阵

| ID | 场景 | 必须断言 |
|---|---|---|
| Q01 | 空库 | 全局计数为 0，items=[]，无 next_cursor，无隐式创建对象 |
| Q02 | 四类、每类 QUEUED/RUNNING/DONE/FAILED/无 dispatch | 全部可发现；视图与双状态准确；缺项计数补 0 |
| Q03 | COMPLETE 无 dispatch、PARTIAL+DONE、仅 submit | 未入队不冒充 QUEUED；DONE 不改写原 Run 状态 |
| Q04 | event 关联 Study、旧 feature 行、历史类型 fallback | 与权威类型规则一致，身份不重复，kind 计数正确 |
| Q05 | 孤立 queue 行、kind mismatch、未知持久状态 | 返回 warning/raw 字段；未知状态计入 UNKNOWN，总数守恒 |
| Q06 | >100 行、相同时间戳、所有筛选组合 | 静态数据遍历无漏/重；计数准确；Run ID 稳定打破排序平局 |
| Q07 | 非法 cursor/limit/时间/未知字段，含 %/_ 的前缀 | 拒绝不合法请求；前缀不扩张为 SQL 通配匹配 |
| Q08 | 混合队列、kind 筛选、重排相同 Run | queue_position 是全局顺序；重排仍一行；attempt 不因浏览增加 |
| Q09 | active 与 RUNNING 短暂不一致 | 同时显示两份带时间证据，不改写持久状态 |
| Q10 | 临时真实 owner socket | RPC allowlist/参数验证有效；旧 runs.list 默认及 typed offset 行为不变 |
| Q11 | 大数据与调用追踪 | 读取有界；无 get_run/checkpoint/hash/Parquet/全图调用，预算超限报错 |

## 完成证据

实施时新增并运行 `tests/test_scheduler_queries.py` 与 `tests/test_scheduler_owner_rpc.py` 的本增量用例，回归 `tests/test_research_owner_rpc.py`、`tests/test_registry_duckdb.py` 和相关 typed scheduling tests。测试在临时 Registry 和独立 socket 上运行，不连接主服务做故障注入。报告实际命令、版本、测试数、耗时及跳过原因；S01 完成不表示 WebUI 已交付。
