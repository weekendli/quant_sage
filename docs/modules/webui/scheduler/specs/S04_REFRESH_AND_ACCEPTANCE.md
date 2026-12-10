# S04：自动刷新、异常状态与完整验收

状态：**COMPLETE（源码/隔离验收）；NOT DEPLOYED**；前置：S03 已交付可运行模块。实际证据见 [RESULTS](../RESULTS.md)。

## 实现要求

1. 新本地 scheduler.js 仅作用于 scheduler 页面。默认一轮完成 5 秒后启动下一轮；list 刷 summary+当前页，detail 只刷新 header。总并发有界，同一资源最多一个请求；不预取全部页、不轮询隐藏 section。
2. 提供暂停/继续、立即刷新、最后成功时间、当前错误与 stale 标识。暂停时当前已显示数据注明采样时间，不伪称实时。页隐藏停止请求，恢复可见后立即刷新；卸载取消请求。
3. AbortController 配合 generation token，筛选、分页、手动刷新使旧 generation 作废；晚到响应不得覆盖新筛选页面。异常后 10/20/40/60 秒退避，成功恢复默认；不对用户参数错误无限重试。501 保持模块不支持提示，等待用户显式刷新，不自动重启 owner。
4. 刷新失败保留最后成功数据并显示 stale；部分资源成功只更新其区域及时间，不把失败区域标新鲜。owner 摘要与 list 的独立采样时间保留，不宣称同一次 HTTP 轮询的跨 RPC 原子快照。
5. 刷新保留焦点、视图、筛选、分页 cursor、section 展开状态，避免整页跳转。历史 Run 终态详情停止自动轮询，仅手动刷新；owner recovery 状态仍可在总览观察。离线不推断任务已结束/失败。

## 完整验收

| ID | 类型 | 操作与通过标准 |
|---|---|---|
| A01 | 刷新 | 可控延迟/乱序响应、快速筛选切换，旧响应不覆盖；无重叠轮询 |
| A02 | 生命周期 | 页面隐藏/显示、暂停/继续/离开、终态详情，请求数与规则一致 |
| A03 | 离线 | 临时 owner 断连/超时再恢复；旧数据保留并 stale，时间不更新为伪成功 |
| A04 | 类型与状态 | 四类全覆盖；QUEUED→RUNNING→DONE/FAILED；未入队不会自动执行；异常组合保留 |
| A05 | 恢复语义 | 临时 owner 的已有恢复 fixture 展示 recovery phase/error，RUNNING 恢复为 QUEUED 后可见；浏览不触发新入队 |
| A06 | 安全与只读 | 请求前后业务表/产物无变更；无任意 SQL/RPC/path/敏感配置透出；禁止触碰主服务做 kill 测试 |
| A07 | 性能 | 临时 10,000 Runs + 30,000 stages，20 次预热后采样的串行请求 P95≤2s，响应≤512 KiB 且小于 RPC 上限；记录方法/硬件/查询数；超预算稳定退出 |
| A08 | 浏览器 | 使用 agent-browser skill（实施时读取）验证桌面/移动、无 JS、导航/回链、分页/时区、空态/异常/过期/焦点，控制台无新增错误，保存截图 |
| A09 | 真实只读 | 读取已有登记任务，记录 run_id、kind、scope、状态、时间、进度来源及与 owner 结果的核对；不新提交/执行任务 |
| A10 | 打包与兼容 | 临时构建 wheel/安装，入口、模板子目录、新 JS 可用；旧 owner 的 501 可解释，原页面可用 |
| A11 | 全部回归 | 新 tests + 原 WebUI、owner/registry、event/composite/phenomenon 相关测试通过；已知既有失败明确归因，不冒充通过 |

性能 fixture 不要求真的执行 10,000 个任务或 30,000 个数值阶段，仅构造合法元数据。真实验收如缺任一类型，报告具体缺失，用 fixture 补测试，不把 fixture 身份写成真实任务。所有重启/故障测试在临时环境，不以自动测试授权操作生产。

## 目标验证命令与报告

下列新增测试名是实施目标，当前尚未创建或运行，不是验收结果：

```bash
python -m pytest -q tests/test_scheduler_queries.py tests/test_scheduler_owner_rpc.py tests/test_webui_scheduler.py
python -m pytest -q tests/test_webui_http.py tests/test_webui_results.py tests/test_research_owner_rpc.py tests/test_registry_duckdb.py
python -m pytest -q tests/test_event_run_scheduling.py tests/test_composite_owner_rpc.py tests/test_phenomenon_owner_rpc.py
git diff --check
```

按项目实际可用环境运行 Ruff；新增 JS 的行为可用项目现有测试机制或浏览器受控响应验证，不为本模块引入整套 Node 构建基础设施。只有必要时安装隔离依赖，遵守机器操作约束。

实施时新建本模块 RESULTS.md，写实际变更、接口版本、精确命令/结果、性能样本、只读证据、截图、真实 refs、缺失项及部署状态。更新 WebUI 使用说明和全局独立模块 tracker；只有必需项实跑通过才标完成。用户本轮没有要求提交、推送或部署，本 spec 不构成这些动作的授权。

## 发布与回滚交付

交付可审阅代码、测试和使用说明，复用现有 WebUI 启动方式。发布前核对主 owner 版本和长任务状态，部署另行安排。首版无 schema migration；回滚先撤回 WebUI 新路由/导航并保留旧 API 兼容 owner，避免中断研究计算。需要服务重启或映射变化时，说明具体命令、影响与回滚并按 ops 留日志及服务记录，不自动扩大访问范围。
