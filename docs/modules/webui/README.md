# Research WebUI 文档入口

现有 WebUI 提供只读能力目录、研究对象、运行与结果浏览。各子模块沿用同一应用、ResearchReader 与 owner RPC，不另建 Web 服务。

## 基础模块

- [产品需求](PRD.md)
- [页面设计](DESIGN.md)
- [技术方案](TECHNICAL_PLAN.md)
- [执行 Spec](SPEC.md)
- [实施说明](IMPLEMENT.md)
- [验收清单](VERIFY.md)
- [已实施结果](RESULTS.md)

基础模块的历史实现与验收状态以 RESULTS.md 为准，不代表新增子模块已完成。

## Scheduler 子模块

[Scheduler 文档入口](scheduler/README.md)：全局任务列表、执行中/待执行、未入队、任务明细与自动刷新。状态：**COMPLETE（源码与隔离验收）；NOT DEPLOYED**。实施、性能、浏览器和真实只读证据见 [RESULTS](scheduler/RESULTS.md)。

- [产品需求](scheduler/PRD.md)
- [技术实现方案](scheduler/TECHNICAL_PLAN.md)
- [接口契约与拆分 Specs](scheduler/SPEC.md)：S01 查询 → S02 明细 → S03 WebUI 集成 → S04 刷新与验收。
- [实施与验收结果](scheduler/RESULTS.md)：代码、RPC、测试、性能、截图、真实验收缺口与回滚。
