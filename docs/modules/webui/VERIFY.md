# Research Web UI：验收清单

状态：V01–V13 已执行并通过，证据见 [RESULTS.md](RESULTS.md)（2026-11-08）。验收包含查询正确性、浏览器行为和有限真实数据证据。

| 验收项 | 对应需求 | 必须证明的行为 |
|---|---|---|
| V01 能力目录 | R01–R03 | 空库显示内置能力且未登记；注册自定义项可见；pending、backend unknown/unavailable 分开；与权威目录一致 |
| V02 时间规则 | R03 | L/W/stride/H 不混淆；不硬编码前端 horizon 列表；snapshot 与 trailing pending 独立 |
| V03 对象发现 | R04–R07 | sources/studies/sets/runs 可分页发现；旧版本/revision 可查；筛选准确且不全量加载 |
| V04 分页错误 | R12 | 101 条以上记录跨页不重复漏项；cursor 换筛选拒绝；未知字段/无效区间/过长 q 拒绝 |
| V05 结果复用 | R08/R10 | SPEC §4 集合扩展/仅增量集合、生产与消费不同 Run、相同 result_id 去重 |
| V06 覆盖质量 | R08 | partial/failed/unselected/no-work、source gap、missing artifact、n_total=0 与 null 保留后端意义 |
| V07 预览 | R09 | 最多 500 行/100 refs；分页和范围过滤；来源/split 不丢失；没有自动 fill/join |
| V08 血缘 | R11 | item/output→Feature→Result→source/split/producer/consumer/Review 可追溯；跨 Study 缓存来源不伪造 |
| V09 单 owner | R12 | 真实 socket 集成；Web 零 DuckDB 连接；拒绝任意 RPC/路径/SQL；数据和配置未变 |
| V10 成本预算 | R12 | 超 500 分区拒绝；owner 内工作超时生效；浏览器离开/换筛选不会反复查询；列表不隐式校验全部文件 |
| V11 页面质量 | R01–R12 | 深链接恢复、键盘操作、loading/empty/error/partial、离线和超时、迟到请求、时区切换正确 |
| V12 分发运行 | R12 | 可选 webui extra；wheel 安装后模板/static 可用；CLI 默认 loopback，非 loopback 拒绝 |
| V13 真实冒烟 | R04–R11 | 使用已有研究/数据的有限范围实际浏览，记录精确 refs、范围、截图、命令和限制 |

测试分三层：pytest 检查 owner/HTTP 可观察行为；真实 owner socket 集成验证连接与一致性；使用浏览器技能进行端到端页面验证。主要 seam 是 HTTP interface，fixtures 注入 reader；不要只 mock HTML 文案或对内部函数逐行写测试。

建议新测试文件：test_research_discovery.py、test_webui_http.py、test_webui_results.py；确需浏览器自动化时补独立脚本及运行说明。修复 owner 路径后回归 test_research_owner_rpc.py、test_research_queries.py；执行既有项目 Ruff 和适当 pytest，不修改已有失败用例掩盖问题。

实施时使用 `/data/src/research/.venv/bin/python -m pytest -q` 执行完整套件；
2026-11-08 结果为 `376 passed`。Web 定向回归为 `24 passed`，目标代码 Ruff
通过，wheel 安装与真实 owner 浏览器冒烟通过；详见 [RESULTS.md](RESULTS.md)。

健康验证可能新增 health audit 记录；V09 允许此既有行为，但 Study revisions、FeatureSet/Feature 内容、Run 执行记录和数值文件必须不变。环境探测不能修改目录登记。不得执行新计算来凑齐 UI 验收结果。

完成报告必须包含：已通过项、未通过/跳过项及原因、测试命令/依赖版本、真实对象 refs 和范围、截图、查询预算证据。只有 W01–W04 与本清单通过才标记 Web UI COMPLETE。
