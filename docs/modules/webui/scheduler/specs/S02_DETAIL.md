# S02：任务明细与进度证据

状态：**COMPLETE（源码/隔离验收）**；前置：S01 通过并固定 [接口契约](../SPEC.md)。职责为 owner 侧 detail/stages/refs。实际证据见 [RESULTS](../RESULTS.md)。

## 目标与文件

扩展 scheduler_queries.py、Registry 的专用投影、service/rpc 及对应测试，交付 `scheduler.tasks.get/stages/refs`。不通过原 runs.get 轮询路径触发哈希验证、全阶段图重建或数值读取。

## 实现要求

1. 明细头读取同一 run_id 的原始 Run/dispatch/stage 证据，按 SPEC 输出 context/configuration/execution/times/progress/errors/references/warnings。明细与列表类型、双状态使用同一规则。
2. 按 kind 投影已持久化的 Study/revision、FeatureSet、source/split/scope、config/request/identity hash。无 Study 的 typed Run 不伪造 Study 或 source。大引用集合只提供有限摘要/计数与后续 refs 分页。
3. stages、inputs、artifacts 独立 SQL/登记 metadata 分页；不可先 get_run_stages 或构建完整 frozen execution 对象再切片。若引用仅存于大 JSON，需实现字段投影/有界解析读取；不可因原结构不方便退回全量图读取。没有可用引用时区分“没有”“未登记”“读取异常”。
4. 进度首先读取受控已存 metrics；event/composite 可读取预算内可信 checkpoint 摘要；feature 按同身份/范围的 stage 计数或已存 work summary 提供进度，必须标明 unit；phenomenon 无活动进度时显示 unknown 或仅终态 metrics，不造百分比。
5. 不按 dispatch.updated_at 填 last_progress_at。checkpoint 读取前检查允许 root、实际解析路径、符号链接和 256 KiB 限额；超限/损坏/无权限等为局部 warning。若需报告最近更新时间，必须说明来自 checkpoint/stage metrics；仅 mtime 不是算法进度心跳。
6. QUEUED 可计算当前排队等待时长；started_at/finished_at 仅使用与当前 attempt 对应且可靠的已有证据，无法与当前 dispatch attempt 关联则为 null 并注明。不得把上次 stage 成功时间显示为本次调度完成时间。空时间不显示运行耗时。
7. dispatch attempt 与 stage attempt 独立。当前 schema 没有完整历史，接口/UI 不输出伪造 attempts 数组或完整事件时间线；当前错误也不能冒充历史所有失败原因。
8. 错误按 dispatch/run/stage 来源分别返回；没有 code 时允许 null，不捏造已解决结论。消息做限长及敏感信息清理，保留可诊断的身份和 request_id。artifact health 只展示已有证据，未查为 unverified。
9. orphan queue 明细仍可查，Run 相关 section 标不可用并 warning；run 与 queue 都不存在时 404。一个 stage/引用损坏时基本信息仍可见，其 section 返回稳定局部诊断，不无限重试。

## 验收矩阵

| ID | 场景 | 必须断言 |
|---|---|---|
| D01 | 四类型正常/仅登记/直接完成 Run | context 与真实身份一致，无缺字段误报；双状态不丢 |
| D02 | progress 无 total、零 total、部分完成、completed>total | percent 合法才计算；未知/零项/异常均可解释 |
| D03 | event/composite checkpoint 正常/缺失/损坏/过大 | 正确摘要或 warning；无无界 read_text；基本明细可读 |
| D04 | checkpoint 路径/符号链接逃出 root | 拒绝读取；不返回文件正文或任意主机路径 |
| D05 | dispatch 更新但无进度；stage 属于旧 attempt | 不伪造 last_progress_at 或当前 attempt 起止时间 |
| D06 | 30,000 stages，>100 refs，长错误及配置 | 实际分页有界，truncated 准确，字段限长；不重建全图 |
| D07 | 配置包含敏感值、用户内容含 HTML | server 白名单/清理；结果不含敏感配置，消息可安全转义 |
| D08 | 产物文件缺失/损坏，已登记历史健康 | 查询不扫描/rehash；保留健康证据及 checked_at，不报新健康成功 |
| D09 | FAILED + stage 错误、BLOCKED、合法空产物 | 保留各错误/状态；空产物不自动判失败 |
| D10 | orphan queue、全未知 ID、section cursor 混用 | 异常详情可用；未知 404；跨 Run/section cursor 拒绝 |

## 完成证据

扩展 S01 的 queries/owner 测试；使用序列化 fixture 覆盖四类实际记录结构，不只 mock 一个字典。断言读取前后 queue、Run、stage、artifact metadata 与文件 hash 不变；检查不调用 completed artifact verification 或数值执行。记录实际命令和预算结果，不能把 UI 已有 get_run 的成本当本增量的可接受默认值。
