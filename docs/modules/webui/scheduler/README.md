# WebUI / Scheduler 子模块

所属模块：[Research WebUI](../README.md)。本目录集中维护 Scheduler 子模块的需求、技术方案与拆分 specs。

日期：2026-11-13。状态：**COMPLETE（源码与隔离验收）；NOT DEPLOYED**。实现、测试、浏览器证据、性能与真实只读验收见 [RESULTS.md](RESULTS.md)。本次没有修改主数据库、运行中 owner、nginx、systemd 或生产部署。

| 交付物 | 内容 |
|---|---|
| [PRD](PRD.md) | 用户需求、页面、状态语义、范围与成功标准 |
| [技术实现方案](TECHNICAL_PLAN.md) | 当前代码依据、owner 查询扩展、HTTP/Reader/模板集成、性能与兼容 |
| [Spec 总表](SPEC.md) | 固定接口契约、字段、拆分顺序、需求追踪与整体验收 |
| [S01 查询与列表](specs/S01_QUERY.md) | 统一任务投影、状态筛选、计数、分页、队列顺序 |
| [S02 任务明细](specs/S02_DETAIL.md) | 有界阶段/输入/产物、错误与进度、时间证据 |
| [S03 WebUI 集成](specs/S03_WEBUI.md) | Reader、HTTP、导航、总览/列表/详情及已有页面链接 |
| [S04 刷新与交付验证](specs/S04_REFRESH_AND_ACCEPTANCE.md) | 轮询、过期数据、浏览器/owner/真实只读验收、发布回滚 |
| [实施结果](RESULTS.md) | 代码位置、RPC 契约、测试、性能、截图、真实验收、缺口和回滚 |

实际实施顺序：S01 → S02 → S03 → S04。主 agent 按序协调查询、明细、WebUI 与轮询角色，并在每个增量后独立复验；S04 另由独立 reviewer 执行浏览器与缺陷审计。未执行旧 WebUI 文档中的历史实施任务。

设计依据为当前工作区源码，包含尚未提交的既有实现；不据旧文档状态推断生产环境已部署。原 [WebUI 基线](../PRD.md)、[技术方案](../TECHNICAL_PLAN.md) 和 [Event 调度规格](../../event_run_scheduling/SPEC.md) 保持有效，本子模块是 WebUI 的只读观测扩展。

## 使用

沿用现有 WebUI 启动方式，并确保 owner 与 Web 进程加载本次源码：

```bash
quantsage research owner serve \
  --database /absolute/path/research.duckdb \
  --socket /tmp/quantsage-owner/owner.sock

quantsage-webui \
  --database /absolute/path/research.duckdb \
  --socket /tmp/quantsage-owner/owner.sock \
  --host 127.0.0.1 \
  --port 8765
```

打开 `/scheduler`。列表支持五视图、类型/双状态/ID/创建时间筛选和深链接；详情用
`section=stages|inputs|artifacts` 浏览独立分页。自动刷新在每轮完成后等待 5 秒，
支持暂停、手动刷新、隐藏页暂停、退避和 stale 标记。

旧 owner 缺少新 RPC 时页面显示模块不支持；需要单独安排 owner/WebUI 升级窗口。本轮未部署主服务。
