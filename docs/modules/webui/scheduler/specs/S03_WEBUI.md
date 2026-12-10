# S03：接入当前 WebUI

状态：**COMPLETE（源码/隔离验收）**；前置：S01/S02 接口及测试通过。实际证据见 [RESULTS](../RESULTS.md)。

## 文件与边界

扩展 ResearchReader Protocol/RpcResearchReader；新增 routes_scheduler.py、scheduler_projections.py、templates/scheduler/；修改 app.py 注册 router、base.html 导航及必要 CSS。扩展 tests/webui_fixtures.py 和新增 test_webui_scheduler.py；旧 reader fixtures 需保持原页面可用。不新建 Web 服务/数据库连接，不新增前端构建链。

## 行为

1. 五个 Reader 方法严格映射固定新 RPC；禁止通用 rpc passthrough。同步 HTTP handler 遵从现有线程池模式与累计 request deadline。增加固定 GET API，参数严格校验，HTTP meta/request_id 沿用既有格式。
2. 桌面 sidebar、移动菜单均增加 Scheduler，active_nav=scheduler；总览页提供入口。仅新模块请求新 scheduler API，旧 owner 下原首页/研究页不因新接口缺失整体失败。
3. `/scheduler` 首次服务端渲染 summary+当前 list 页；展示全局卡片、容量口径、recovery、视图和筛选；卡片链接切换对应 view 并清 cursor。表格状态按原始双状态显示，无图数据可显示未提供。
4. 筛选 URL 持久化 view/kind/status/ID/创建时间/limit/cursor/tz；清除筛选返回默认 all。页链接保留条件；错误参数 422 有可操作提示。不得后台循环请求全部页计算卡片。
5. detail 页显示基本身份与分区化信息；首次只读 header，打开 section 后加载该 section 一页。无 JS 时通过 query 参数与链接正常分页。返回列表携带经过白名单重建的筛选参数，不接受任意外部 return URL。
6. 复用现有 datetime 时区格式及 status 样式；无可靠时间显示未记录，0/false 与 null 区分。当前页进度不宣称全量完成；错误、异常引用、research_only/availability_unverified 等标记不能被成功颜色遮盖。
7. Study/FeatureSet 中已有 Run 行和原 Run 详情增加调度明细链接；Scheduler context 只对真实存在的对象生成研究链接，参数正确 URL 编码。输入/产物没有已有浏览页时显示可复制 ref，不生成猜测路径或下载按钮。
8. 不显示执行/恢复/取消/暂停控件；无任意文件下载、日志 tail 或 shell 命令执行。无第三方 CDN；动态 DOM 使用 textContent/安全模板，用户提供错误文本不可执行脚本。
9. unknown method 映射 501 模块不支持；503/504 清楚显示 owner 离线/超时，空队列只有成功查询确实为空时展示。首次加载错误和曾成功后刷新错误分开处理。

## 验收矩阵

| ID | 场景 | 必须断言 |
|---|---|---|
| W01 | fixture HTTP + 独立真实 owner | 端到端到达同一 RPC；Web 不创建 Registry 或直连 DuckDB |
| W02 | 卡片/五视图/多页/筛选深链接 | total、matched_count、页行数区分；URL 重开恢复条件 |
| W03 | 四类 detail、stages/refs 分页 | 不依赖 JS 可浏览；列表与详情身份、状态、时间一致 |
| W04 | 桌面/移动导航、长 ID/错误 | 可到达模块、可打开详情，无内容遮挡关键操作 |
| W05 | UTC/Shanghai、null/0/零工作 | 时间相差正确、无本地无时区猜值，无假百分比/耗时 |
| W06 | Study/集合/Run 双向链接 | 精确身份参数正确；缺对象/缺研究上下文不造链接 |
| W07 | 404/422/501/503/504/局部 warning | 正确状态与 request_id；不将错误变为空表 |
| W08 | 注入 HTML/外部 return URL/未知字段/路径参数 | 安全转义、限制回链，拒绝越界与任意 RPC |
| W09 | 旧 WebUI 自动测试 | 原目录、研究、结果/比较、健康校验约定保持有效 |

## 完成证据

运行新增 HTTP 测试及 `tests/test_webui_http.py tests/test_webui_results.py`，检查 package data；记录实际命令和未通过项。S03 交付静态和手动刷新可运行页面，自动刷新及最终浏览器验收由 S04 完成，不预标整个模块已验收。
