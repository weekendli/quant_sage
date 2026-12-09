# WebUI / Scheduler 子模块 — Implementation Results

状态：**COMPLETE（源码与隔离验收）**。日期：2026-11-13。生产部署：**NOT DEPLOYED**。

## 交付范围

Scheduler 已接入现有 FastAPI/Jinja2 WebUI、`ResearchReader` 和同用户 Unix-socket owner；没有第二份任务状态、Web 直连 DuckDB、独立调度器或数据库 migration。

| 层 | 位置 | 内容 |
|---|---|---|
| Owner query | `quantsage_discovery/research/scheduler_queries.py` | summary/list/detail/stages/refs、HMAC cursor、计数守恒、队列位置、进度/错误/引用投影、checkpoint 边界与 2s interrupt |
| Registry seam | `quantsage_discovery/core/registry.py` | 单回调只读 `scheduler_read`；入队、领取、恢复和 worker 语义未改 |
| RPC/service | `research/service.py`、`research/rpc.py` | 五个固定只读方法、严格参数 allowlist 和稳定错误码 |
| Web | `src/module/webui/reader.py`、`routes_scheduler.py`、`scheduler_projections.py`、`app.py` | 固定 GET 路由、Reader adapter、错误映射和安全链接重建 |
| UI | `templates/scheduler/`、`static/scheduler.js`、`static/app.css` | 五视图、筛选/分页/深链接、详情分区、暂停/刷新/退避/stale、桌面与移动布局 |
| Tests | `tests/test_scheduler_*.py`、`tests/test_webui_scheduler.py` | S01–S04、HTTP、临时 owner socket、浏览器和性能 fixture |
| Packaging | `pyproject.toml` | `templates/scheduler/*.html` 与 `static/*` 进入 wheel |

## 启动

沿用现有 WebUI；owner 和 Web 必须加载本次源码版本：

```bash
python -m pip install -e '.[webui]'
install -d -m 700 /tmp/quantsage-owner

quantsage research owner serve \
  --database /absolute/path/research.duckdb \
  --socket /tmp/quantsage-owner/owner.sock

quantsage-webui \
  --database /absolute/path/research.duckdb \
  --socket /tmp/quantsage-owner/owner.sock \
  --host 127.0.0.1 \
  --port 8765
```

入口：`/scheduler`、`/scheduler/tasks/{run_id}`。固定 JSON GET：

```text
/api/scheduler/summary
/api/scheduler/tasks
/api/scheduler/tasks/{run_id}
/api/scheduler/tasks/{run_id}/stages
/api/scheduler/tasks/{run_id}/refs?section=inputs|artifacts
```

旧 owner 只支持旧 RPC 时，Scheduler 返回 `SCHEDULER_UNSUPPORTED`/501；原 WebUI 页面继续可用。

## RPC 契约

| Method | 返回 | 关键边界 |
|---|---|---|
| `scheduler.summary` | `scheduler_summary_v1` | 全局 task/dispatch/kind 计数；`capacity_used=QUEUED+RUNNING`；owner active 与 DB 独立采样 |
| `scheduler.tasks.list` | `scheduler_task_page_v1` | 五视图、类型/双状态/ID/前缀/时间筛选、SQL keyset 分页、matched_count、全局 queue_position |
| `scheduler.tasks.get` | `scheduler_task_detail_v1` | summary/context/configuration/execution/times/progress/errors/references/warnings |
| `scheduler.tasks.stages` | `scheduler_stage_page_v1` | 单 Run 阶段独立分页 |
| `scheduler.tasks.refs` | `scheduler_ref_page_v1` | inputs/artifacts 独立分页；不返回 URI/路径，健康状态为 unverified |

错误：`SCHEDULER_UNSUPPORTED`→501、`SCHEDULER_TASK_NOT_FOUND`→404、`INVALID_CURSOR`→422、`QUERY_BUDGET_EXCEEDED`→422；owner 离线/超时为 503/504。RPC 错误在 Web 边界移除 socket/database 路径和私有详情。

## 状态与证据语义

- 一次任务以 `run_id` 为身份，展示最新 queue dispatch；不虚构 attempt 历史。
- `NOT_QUEUED`、`QUEUED`、`RUNNING`、`DONE`、`FAILED`、`UNKNOWN` 与原始 Run 状态分开；DONE 不自动等同 Run COMPLETE。
- queue position 在全部 QUEUED 行的 `(requested_at, run_id)` 顺序上计算，再应用筛选；实际测试与 `claim_research_tasks` 顺序一致。
- owner active 是独立内存采样；与持久化 RUNNING 暂时不一致时两份证据都保留。
- 进度只来自 stage metrics/stage 聚合/受控 event、composite checkpoint。缺 total 时 percent=null；零工作显示“无工作项”；`dispatch.updated_at` 不冒充 progress time。
- 无法可靠关联当前 dispatch attempt 的 stage 起止时间返回 null；stage attempt 与 dispatch attempt 分开。
- checkpoint 只读取派生路径，拒绝 root 外/符号链接，最大 256 KiB；损坏/超限为局部 warning。
- 输入/产物只展示登记 ref，不扫描、不 rehash、不生成下载路径。

## 自动验证

最终命令与结果：

```text
/data/src/research/.venv/bin/python -m pytest -q \
  tests/test_scheduler_queries.py tests/test_scheduler_detail.py \
  tests/test_scheduler_owner_rpc.py tests/test_webui_scheduler.py \
  tests/test_webui_http.py tests/test_webui_results.py
63 passed, 1 warning in 21.86s

/data/src/research/.venv/bin/python -m pytest -q \
  tests/test_research_owner_rpc.py tests/test_registry_duckdb.py \
  tests/test_event_run_scheduling.py tests/test_composite_owner_rpc.py \
  tests/test_phenomenon_owner_rpc.py
64 passed in 67.22s

node --check src/module/webui/static/scheduler.js
PASS

ruff check <Scheduler/WebUI/backend changed files>
All checks passed

git diff --check
PASS
```

唯一 warning 为现有 Starlette `BlockingPortal` deprecation。Unix socket/TestClient 在受限 sandbox 中以 EPERM 失败或挂起，因此相关测试在隔离提权环境运行；测试只使用 pytest 临时 Registry/socket。

覆盖包括：四类型和五视图、孤立队列、kind mismatch、未知状态、Study-associated event、PARTIAL+DONE、125+ 相同时间分页、字面前缀、时间半开区间、queue claim 顺序、owner active 不一致、详情四类 context、未知/零/不一致进度、checkpoint 缺失/损坏/超限/逃逸、重复 refs、30,000 stages、长错误/配置、cursor 混用、旧 owner 501、503/504、HTML 注入、外部 return URL、Web 无 Registry 直连和真实临时 owner HTTP 链路。

## 性能验收

最终测量文件：[performance-20261113.json](performance-20261113.json)。

- Fixture：10,000 Runs；一个 Run 30,000 stages；150 个带 input/artifact refs 的 stage；DuckDB 约 16.0 MiB。
- 方法：HTTP → `RpcResearchReader` → 临时 owner Unix socket；每个场景 20 次预热后 20 次串行采样。
- 临时 owner 的 dispatcher/background recovery 线程暂停，避免合成任务被领取或执行。
- 环境：Brighton，AMD Ryzen 7 7840HS，16 CPU，Python 3.12.3，DuckDB 1.5.5。

| 场景 | P95 | 最大响应 |
|---|---:|---:|
| `/scheduler` 页面（summary+list） | 0.0648 s | 53,890 B |
| summary API | 0.0215 s | 1,657 B |
| tasks all API | 0.0440 s | 21,168 B |
| tasks queued API | 0.0332 s | 21,380 B |
| 30k-stage Run detail | 0.0300 s | 3,117 B |
| stages 第 1 页 | 0.0203 s | 15,501 B |
| inputs 第 1 页 | 0.0240 s | 16,911 B |

所有 P95 < 2 s，所有响应 < 512 KiB。列表/详情只做有界 Registry callback；DB callback 数分别为页面 2、其余查询 1。

真实主 Registry 验收首次暴露了大 graph JSON 的预算问题（33 个 Run，最大 graph 9.3 MB）。查询已改为先使用研究计划/类型前缀等廉价身份，只有模糊记录才做有界的 64 KiB graph probe；真实 feature 列表从预算超限降至约 0.22 s。新增 4 MiB graph 回归测试，防止回退。

## 真实只读验收

证据：[real-registry-acceptance-20261113.json](real-registry-acceptance-20261113.json)。

- 源 Registry：`artifacts/research/registry.duckdb`，SHA-256 验收前后均为 `7c6d6876…81760c61`。
- 主 Registry 当前 33 个 Run、均识别为 feature；live owner `runs.list` 返回 33 项。
- 稳定完成 Run：`run_a079f09bf58a4e57bb014f400ecd3bab`，Study `treasury_2025_3plus5_low_redundancy` revision 2，FeatureSet `treasury_low_redundancy_v1@2`，source `cffex_treasury_l2_20250106_20250115@1`，T2503/TF2503/TL2503/TS2503，2025-01-06 01:30Z–2025-01-15 07:15Z。
- Scheduler 读回：Run `COMPLETE`、dispatch `DONE`、attempt 1；progress 1,664/1,664 work_items，来源 `stage_runs.aggregate`；1,664 stages、1,344 inputs、3,328 artifacts；每类 section 首 5 项且 `truncated=true`，artifact health `unverified`。
- live owner 对同一 Run 的 `runs.list` 身份、Study revision、FeatureSet、source、scope、split、Run status、时间与 Scheduler context 一致。
- 本次只发送 GET；未提交、入队、执行、取消或恢复任务。主 owner、主 WebUI、nginx、systemd 均未重启。
- 主 Registry 当前没有 event/composite/phenomenon 实例，也无可用于 live queue-position 的 QUEUED 任务；这些条件由 typed fixtures 覆盖，不冒充真实验收。

## 浏览器与可访问性

使用 `agent-browser` skill；桌面 `1440×1000`、移动 `390×844`、禁用 JavaScript 独立会话、独立真实临时 owner。最终 console messages 和 page errors 均为空；Scheduler 页面 axe-core 最终 `violations=0`（仅保留背景渐变导致的 contrast `incomplete`）。

独立 reviewer 曾发现 socket 绝对路径泄露、detail 顶部状态不同步、离线全局连接仍为绿色、限制标签重复和对比度不足。主 agent 已修复并重新验证：离线错误只显示通用消息且 details 为空；header run/dispatch badge 与 live grid 同代更新；503/504/network 时全局连接转红；限制标签去重；对比度达到 axe 0 violations。

截图：

- [01-overview-desktop.png](screenshots/01-overview-desktop.png)
- [02-queued-filter.png](screenshots/02-queued-filter.png)
- [03-detail-progress.png](screenshots/03-detail-progress.png)
- [04-detail-stages.png](screenshots/04-detail-stages.png)
- [05-mobile-overview.png](screenshots/05-mobile-overview.png)
- [06-no-js.png](screenshots/06-no-js.png)
- [07-paused.png](screenshots/07-paused.png)
- [08-offline-stale.png](screenshots/08-offline-stale.png)
- [09-detail-mobile.png](screenshots/09-detail-mobile.png)
- [10-detail-status-synced.png](screenshots/10-detail-status-synced.png)
- [11-owner-offline-redacted.png](screenshots/11-owner-offline-redacted.png)

独立 reviewer 的修复前证据 [10-detail-status-mismatch.png](screenshots/10-detail-status-mismatch.png) 保留用于审计，不代表最终状态。

浏览器实测还包括约 5.004 s 的完成后轮询间隔、无重叠请求、暂停 7 s 无请求、隐藏页面停止、恢复可见立即刷新、503 退避 10→20 s、501/422 停自动重试、partial region stale、乱序旧响应不覆盖新 generation、终态 detail 停止轮询和焦点保持。

## Wheel 与兼容

- Wheel：`/tmp/qs-scheduler-wheel-delivery-vosjuv/quantsage_discovery-0.1.0-py3-none-any.whl`
- Size：约 1.5 MiB；SHA-256 `bc76af729659b0a1fbfc5c702929852a5affa5bd7b1dba462ade946609b73f4c`
- 临时 venv 安装后 `quantsage-webui --help` 通过；`routes_scheduler.py`、Scheduler 模板子目录和 `static/scheduler.js` 均存在。
- Scheduler 新方法不修改既有 `runs.list` 默认 feature/typed offset、owner/Registry、Event/Composite/Phenomenon 调度测试；对应 64 项回归通过。

## 部署状态与限制

- **未部署。** 当前 live `quantsage-research-owner.service` 和 `quantsage-webui.service` 均 active/enabled，但 live owner 的 `scheduler.summary` 明确返回 `INVALID_REQUEST: method is not in the RPC allowlist`。生产 owner/WebUI 仍需单独升级与重启窗口。
- 主 Registry 的稳定 Run 验收使用 CoW 副本和暂停 dispatcher 的临时 owner；源库 hash 未变。活动 owner 的文件快照不包含后续 WAL，不能把副本 dispatch 计数当作 live queue truth。
- 主 Registry 当前没有 event/composite/phenomenon 任务，真实类型覆盖缺失；混合类型、孤立行、mismatch、旧 owner 和故障交互由 fixtures 覆盖。
- 不提供执行、恢复、取消、暂停调度、优先级、cron、日志/文件下载、任意 SQL/RPC 或 Web 直连 DuckDB。
- 未创建 migration，未修改入队/领取/worker/recovery 语义，未执行新研究计算。

## 影响与回滚

影响仅为源码、测试、Web 静态资源、package data 和文档。主 owner、主 Registry、生产服务和 nginx 未改变。

回滚：撤回新增 Scheduler 模块、router/Reader 方法、模板/static、package data、测试和文档；如将来已部署，先撤回 `/scheduler` 路由与导航。由于没有 schema migration，不需要数据库恢复；若 owner 已升级而 API 兼容，可保留 owner，不能为页面回滚直接停止研究任务。
