# Scheduler WebUI：技术实现方案

日期：2026-11-13；状态：**已实施并完成源码/隔离验收；生产服务未升级**。实际结果见 [RESULTS.md](RESULTS.md)。

## 1. 当前实现依据

以下核对的是当前工作区，不能据此断言主 owner 已升级到相同版本。

| 接缝 | 当前证据 | 设计影响 |
|---|---|---|
| 统一队列 | `core/registry.py` 的 migration v8/v9、`enqueue_research_run`、`claim_research_tasks` | 继续使用 research_dispatch_queue，不建第二份任务表 |
| 类型 | `Registry._decode_task_kind`、`ResearchService.execute_run` | feature/event/composite/phenomenon 共用 owner 和执行池 |
| 队列语义 | run_id 主键；status/requested_at/updated_at/attempt/error_json/task_kind | 一行最新 dispatch；重排更新 requested_at；claim 增加 attempt；无完整 attempt 历史 |
| 调度 | `research/rpc.py::_schedule_loop` | 领取按 requested_at/run_id 升序，总并发受同一池限制 |
| owner 概览 | `owner.status`：execution_workers、dispatch_capacity、active_runs/tasks、dispatch_counts/kind_counts、recovery | 复用其语义，但跨内存与数据库证据不宣称原子快照 |
| Run 列表 | `runs.list` 默认 feature；typed all 使用 offset/limit，拒绝 feature 专用筛选 | 不在 Web 拼接所有页，不直接把它当新 scheduler 筛选接口 |
| Run 详情 | `ResearchService.get_run` 分类型；部分详情会验证产物、读取 stages/checkpoint | 不用于自动轮询或逐行调用；需新轻量只读投影 |
| 进度 | event/composite 有 checkpoint 摘要；phenomenon 主要为 stage metrics | 统一来源标签，不能把 dispatch.updated_at 当数值进度时间 |
| Web | `src/module/webui/app.py`、reader.py、routes_research.py、templates/base.html、static/app.js | 扩展同一 FastAPI/Jinja2/原生 JS 应用，沿用包装与样式 |

部分旧文档只写 feature/event/composite，当前源码已出现 phenomenon。本轮包含该现有类型，验收需核对真实部署版本和实际可用 RPC；未部署能力标缺失，不显示虚构结果。

## 2. 集成架构

```mermaid
flowchart LR
    Browser[现有 WebUI 与 Scheduler 页面] --> HTTP[固定 HTTP GET 路由]
    HTTP --> Reader[ResearchReader / RpcResearchReader]
    Reader --> RPC[同用户 Unix socket RPC]
    RPC --> Query[SchedulerQueries 只读投影]
    Query --> Registry[owner 内 Registry 有界查询]
    RPC --> Memory[owner 活动与 recovery 采样]
    Query --> Progress[指定 Run 的受控进度摘要]
```

Web 进程不得打开目标 DuckDB，包括 read_only。owner 内仍由 Registry 现有访问通道序列化数据库操作。复用 RPC envelope、same-UID、大小限制、错误映射、30s 累计 Web deadline；新增 scheduler 查询的 owner 预算目标为 2s，且不突破既有较小的有效预算。超时必须在数据库/查询层实施，不能只取消 HTTP 等待而留下无限工作。

采用同步 FastAPI route 在线程池调用阻塞 RPC，遵循现有实现。首屏不依赖 JS，JS 仅做局部刷新与交互。资源本地加载，沿用 CSP、Host 限制、no-store、Jinja 转义。

## 3. 代码落点

| 文件 | 变更职责 |
|---|---|
| `quantsage_discovery/research/scheduler_queries.py`（新增） | 统一 DTO、计数/列表/详情、类型和状态证据、预算 |
| `quantsage_discovery/core/registry.py` | 参数化 SQL 投影、left join、分页、聚合、阶段/引用有界读取 |
| `quantsage_discovery/research/service.py`、`rpc.py` | 五个新只读接口委托与严格字段验证；内存采样在 owner 侧注入 |
| `src/module/webui/reader.py` | Protocol 和 adapter 新增五个 scheduler 方法 |
| `src/module/webui/routes_scheduler.py`（新增）、`app.py` | 页面/API router 注册及错误映射 |
| `src/module/webui/scheduler_projections.py`（新增） | UI 标签、来源与链接投影；不创建另一份状态真相 |
| `templates/base.html`、`templates/scheduler/*.html` | 桌面/移动导航、列表/明细及局部分页 |
| `static/scheduler.js`（新增）、`static/app.css` | 当前页轮询与布局；避免改变已有页面 JS 事件 |
| `tests/test_scheduler_queries.py`、`test_scheduler_owner_rpc.py`、`test_webui_scheduler.py`（新增目标） | 查询、真实临时 socket、HTTP 与权限测试 |

沿用 `module.webui` 打包路径及现有 webui extra。实现时验证 templates 子目录和新 JS 进入 wheel；不引入 Node、Redis、Celery、WebSocket 或独立前端项目。

## 4. 查询与存储方案

统一任务集合由可识别研究 Runs LEFT JOIN queue，加上 queue 中找不到 Run 的异常记录组成。类型解析遵从当前权威逻辑，优先明确 graph kind/schema，再按既有研究/历史身份规则；不得用 run_id 前缀作为唯一规则。SQL 筛选表达式和 Python 类型解析必须有一致性测试，避免具有关联 Study 的 event 被重复当作 feature。

只在 SQL 中选身份、标量状态、时间与必要 JSON 子字段；不能 SELECT 全 graph/execution/research_plan 后在 Python 解析整张表。列表和计数共用过滤构建器，分页在数据库执行。首版筛选采用所有类型都有的字段，不假装 Study、source、instrument 在所有类型上都有同一存储结构。相关信息可在详情读取；未来扩展跨类型筛选需另定义规范。

摘要统计与页内行在一个 Registry 回调事务里取得，返回 database sampled_at；owner active/recovery 另带 owner_sampled_at。详情 header 和其后 sections 是独立查询，带采样时间，跨请求不保证事务快照。

队列位置在应用 task_kind 等展示过滤之前，对所有 QUEUED 行做 `(requested_at,run_id)` 升序 row_number，投影为 queue_position。队列默认升序；其他视图按 `(created_at,run_id)` 降序；异常记录的 created_at 使用 requested_at 作为排序键并明确来源。

cursor 是 versioned opaque keyset token，绑定规范筛选、视图、排序、page_size 和最后排序键；不依赖 offset，未知版本/篡改/更换筛选拒绝。动态状态变化可能使后续页集合变动，明确为实时遍历而非冻结快照；前端手动回首页获取完整当前集合。服务端不存储每个浏览器的全量快照。

首版无需 schema migration：独立开始/结束时间从可信已有 stage/Run 记录取得并标来源，没有则 null；不以 queue.updated_at 填充。若性能证据表明需要索引/持久化摘要，作为单独 migration 增量审阅，禁止编辑历史迁移 checksum 或暗中扩展本轮范围。

## 5. 任务详情与工作预算

新详情不直接复用重型 `runs.get`。header 仅返回标量和摘要；section 接口独立分页读取 stages、inputs、artifacts，受 row、byte、查询时间三重限制。大 JSON 配置只提供固定字段摘要与 hash/ref，不把裁剪后的对象伪称完整冻结配置。

优先使用已存 stage metrics 和现有可信 checkpoint 摘要；读取 checkpoint 必须限制文件大小（256 KiB）、限定 artifact root 内派生路径并防符号链接逃逸，只读一个指定 Run 的受控文件，不解析浏览器提交路径。超限/损坏返回局部 warning，不导致基本身份/错误不可见；不读取整个大 checkpoint 后截断。确无低成本摘要则进度 unknown。进度时间只接受真实进度来源，旧 get_run 返回的调度时间 fallback 不沿用为 progress。

单页默认 50/最大 100 行，单响应 JSON 目标不超过 512 KiB 且服从现有 RPC 更小的限额；大字段摘要最大 4 KiB，明确 truncated。行无法在预算内安全投影时返回有身份的摘要与 warning，不能静默丢任务。详情 sections 只返回登记引用，不验证文件 hash、不读 Parquet、不枚举磁盘目录、不加载完整 stage 图。

性能目标：在临时 fixture 10,000 Runs、至少一个 30,000 stages Run 上，单请求 P95 ≤ 2s（20 次预热后串行请求；记录硬件与实际规模），超预算有稳定错误；轮询不延长 worker 查询锁到超预算。性能目标若未达到，记录并修复，不在文档预填成功。

## 6. 错误、刷新与兼容

错误契约见 SPEC：未找到 404、参数 422、旧 owner 无方法 501、离线 503、超时 504；沿用 request_id，隐藏栈、socket/数据库绝对路径及敏感配置。owner.status 中 pid/uid/path 不直接全量透出至浏览器。

新方法兼容原 runs/owner API，特别保持 runs.list 的默认 feature 和 typed offset 行为。旧 owner 的 unknown-method 错误映射为 SCHEDULER_UNSUPPORTED，显示“当前 owner 尚未提供 Scheduler 查询”，已有页面继续工作；不自动重启、迁移或降级为 Web 直连库。

默认 5s 的完成后轮询，一轮只获取 summary 与当前页，详情只轮询 header，section 由用户打开/刷新；同一范围请求不得重叠。后台标签页停止，失败 10/20/40/60s 退避；暂停、查询变更和页面离开取消等待。用 generation token 忽略晚到响应；保留旧数据标 stale/最后成功时间。刷新保留筛选、cursor、展开状态和焦点，筛选变更才清 cursor。

## 7. 发布与回滚边界

先完成独立 fixtures、临时 owner、HTTP、浏览器与 wheel 验证，再读当前服务记录安排发布。开发验收不操作主 owner，不结束正在运行的任务。实现方案沿用已有 WebUI 服务、socket、LAN 访问规则，不新增端口或 nginx 发布路径。

本次没有部署授权。将来部署必须明确服务版本兼容和进行中的长任务处置；仅回滚 WebUI 时可撤回新导航/路由；若 owner 已升级而旧 API 兼容，可先保留 owner 到合适窗口，不能为了页面回滚直接停止研究任务。没有迁移时不需要恢复数据库。部署一旦涉及服务映射变化，按 ops 更新 services.md 与 log.md。
