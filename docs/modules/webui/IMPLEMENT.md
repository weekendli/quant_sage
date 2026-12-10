# Research Web UI：subagent 执行说明

本任务目前只有设计文档；不意味着实现或验收完成。读取本目录全部文件后，按顺序交付 W01–W04，每次只推进一个增量。共用单一 Web UI module，不预建其他研究 stage。

## 开始前

1. 阅读根 AGENTS.md、/home/jianl/ops/AGENTS.md、docs/AGENTS.md、COMMON_CONTRACTS.md、ARCHITECTURE.md。
2. 检查 git status；本设计形成时工作区已有大量计算/验收改动，禁止覆盖、清理、回退或顺手修复。重新核对接口，以当前代码为准。
3. 核对 research/service.py、rpc.py、catalog.py、repository.py、queries.py 和 core/registry.py；保留 owner 单进程访问约束。
4. 系统/文件变更按 ops 指令说明目的、命令、影响与回滚，追加操作日志。无需本轮部署 nginx 或 systemd。

## W01：完整只读查询 interface

负责文件：research/discovery.py、service.py、rpc.py，以及必要的 repository/catalog/registry 有界查询。先交付 SPEC §1 全部列表和目录投影，包括环境状态、历史与消费血缘。测试 empty registry、能力未登记、pending、分页、过滤、错误 cursor、source/split 及 lineage。

目录投影不得登记/冻结对象或执行计算。environment probe 单独调用且超时。扩展 coverage 预算必须在 owner 内生效，不只在 Web 线程取消等待。已有接口保持兼容。

完成条件：真实 owner socket 测试通过，列表没有全量 fetch 后切片；写出本增量 RESULTS 证据，未实现页面不标记完整交付。

## W02：可运行 HTTP 与目录页面

负责文件：webui/、pyproject.toml、tests/test_webui_*。交付 app factory 与注入 reader、RPC adapter、错误映射、所有目录列表/详情、Study/FeatureSet/Run 发现及详情 links、模板/static wheel packaging、可选 extra、localhost CLI。Web 不得实例化 Registry。

完成条件：fixture HTTP tests + 真 owner 冒烟；空库可显示能力目录，owner 离线显示 503；wheel 安装产物具备模板和静态资源。CSS/JS 本地加载，无 Node/CDN 运行前置。

## W03：研究结果浏览与集合对照

交付 Study 工作台、限定范围 coverage、item/output/result 映射、producer/consumer、Reviews、跨版本共同/新增/移除、联合长表预览及 pagination。明确 source/split、未校验、范围不足、文件损坏等状态。先表格交付，再做可选当前页折线图；不实现自动宽表 join。

完成条件：SPEC §4 的案例全部自动验证，用户可从浏览器追溯来源，覆盖预算与超时生效。

## W04：整体验收与文档

执行 VERIFY.md；使用真实已登记 source/study/FeatureSet 的有限范围只读冒烟，不启动新计算、不扫描全量数据。若当前环境没有适用登记对象，记录具体缺失及真实验收阻断，fixture 测试可以完成但不能宣称真实验收通过。

更新 README 启动方式、IMPLEMENTATION_STATUS/STEP_IMPLEMENTATION_TRACKER 中独立 Web UI 扩展状态；不得改变未交付算法阶段状态。记录依赖版本、命令、测试结果、截图位置、真实 refs、限制；写本目录 RESULTS.md，不用预填成功模板冒充验收。

## 推荐执行方式

本文件最初作为 W01 → W02 → W03 → W04 的 handoff。2026-11-08 已按该顺序完成 W01、
W02、W03，并用独立 subagent 对 W04/VERIFY 做规格审计；service/rpc/registry
改动保持单一负责人，主 agent 完成集成、修复和最终复验。实际结果见
[RESULTS.md](RESULTS.md)。

可复制任务提示：

```text
实施 QuantSage Research Web UI 的 W01（仅该增量）。
入口 docs/modules/webui/IMPLEMENT.md；读取 DESIGN、PRD、TECHNICAL_PLAN、SPEC、VERIFY。
按现有 owner RPC 与领域契约实现，不直接从 Web 连接 DuckDB，不注册/运行研究对象。
保留用户已有工作区改动；遵守 AGENTS 与 ops 规则。
完成规定测试，记录实际证据和限制后报告；不得把后续增量标为完成。
```

执行下一增量时将 W01 替换为 W02/W03/W04，并附上前一增量证据。
