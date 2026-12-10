# QuantSage · Implementation and Stepwise Documentation

本仓库包含 Python 工作流实现和分步工程文档，用于在不规则金融时序数据上开展可复现研究。Step 01/02、02-A、Step 03、04-A、05-A/05-B 和 ready Step 02–05 E2E A/B/C 已实现并验证。真实 metadata、F07/F08 和后续 Step 06–12 的边界见对应 RESULTS。

## 首次使用

当前 Study / FeatureSet / Run 与 Step 02–05 闭环按 [分步执行规格](EXECUTION_SPEC.md) 的最新执行记录接续；01-A～01-G、02-A、03-A/03-B、04-A、05-A/05-B 与 ready E2E 已完成，不从头重做。每次只执行一个增量，配套阅读 [计算技术方案与执行验收手册](COMPUTATION_PLAN.md)。

1. 在仓库根目录阅读 [AGENTS.md](../AGENTS.md) 和 [implementation status](IMPLEMENTATION_STATUS.md)。
2. 从 [STEP_INDEX.md](STEP_INDEX.md) 选择一个尚未实现的模块；Step 01 和 Step 02 已完成。
3. 按对应模块的 `SPEC.md`、`IMPLEMENT.md` 和 `VERIFY.md` 实施与验收。
4. 记录实际命令、结果和 artifacts；仅在验收通过后推进后续步骤。
5. 后续阶段可使用符合 [COMMON_CONTRACTS.md](COMMON_CONTRACTS.md) 的 fixtures 验证模块逻辑，不得以 fixtures 代替其要求的真实集成验收。

## 全局文档

- [WebUI / Scheduler 子模块](modules/webui/scheduler/README.md)：四类任务的全局列表、五类视图、任务明细、自动刷新与异常状态。2026-11-13 源码与隔离验收完成，证据见 [RESULTS](modules/webui/scheduler/RESULTS.md)；主服务未升级部署。

- [基础 Event Run 调度](modules/event_run_scheduling/RESULTS.md)：已实现并隔离验证类型路由、冻结输入、幂等恢复、v8→v9迁移、RPC/CLI和真实小集成；未部署主owner。
- [组合事件执行器](modules/composite_events/RESULTS.md)：七类已确认规则、两profile、流式runtime、checkpoint、Step7 as-of注释和共享typed dispatch已实现并隔离验证；未部署或执行全季度。
- [Step08 现象发现](steps/08_phenomenon_discovery/RESULTS.md)：共享 Registry/owner/RPC 已实现并完成真实小集成。
- [Step09 假设生成](steps/09_hypothesis_generation/RESULTS.md) 与 [Step10 Discovery Cube](steps/10_discovery_cube/RESULTS.md)：独立 artifact core 已实现并完成真实小集成；共享调度接线仍待完成。
- [Step11 反证与独立验证](steps/11_falsification_and_validation/RESULTS.md)：冻结 split/多重检验/区块推断/placebo、共享 holdout claim、typed owner queue、RPC/CLI 和真实 report-only 集成已完成隔离验证。

- [2025 国债期货 FeatureSet：3 日校准 + 5 日观察](FEATURE_SET_2025_FIVE_DAYS.md)：16 个研究目标、10 个依赖；Study 已创建、FeatureSet @2 已冻结、3+5 日计划 READY，经验相关性未测、未提交 Run。

- [Research WebUI 文档总入口](modules/webui/README.md)：基础模块与 Scheduler 子模块的需求、方案和 Specs。基础模块提供只读能力目录、数据源、Study / FeatureSet / Run / 结果浏览、血缘和集合对照；已实现，验收证据见 [RESULTS](modules/webui/RESULTS.md)。

- [分步执行规格](EXECUTION_SPEC.md)：需求约束、14 个顺序增量、逐项验收、A/B/C 交付与可复制执行提示。
- [计算技术方案与执行验收手册](COMPUTATION_PLAN.md)：当前实现接续点、Step 02–05 计算规则、接口演进、数值验收和 subagent 工作单。
- [实施设计](IMPLEMENTATION_DESIGN.md)：DuckDB 存储、配置解析、范围依赖、执行恢复、接口及分阶段验收。

- [领域模型关键字段](domain.detail.md)：四个核心模型与三个辅助记录的字段、版本、状态和引用约束。

- [领域模型科学评审](DOMAIN_MODEL_REVIEW.md)：后续科学验证阶段的参考，非当前工具前置要求。
- [领域术语](../CONTEXT.md) 与 [领域模型及关系](DOMAIN_MODEL.md)：以 Study / Feature / FeatureSet / Run 管理目标、组合配置、渐进执行和评估，为发现模块准备结果。
- [STEP_INDEX.md](STEP_INDEX.md)：每个阶段的独立实现、验证与规格入口
- [AGENTS.md](AGENTS.md)：Codex 约束，分步提交
- [ARCHITECTURE.md](ARCHITECTURE.md)：项目意图、技术范围
- [COMMON_CONTRACTS.md](COMMON_CONTRACTS.md)：schema / 时间 / 可用性 / 防泄漏契约
- [WORKFLOW_STAGES.md](WORKFLOW_STAGES.md)：DAG、stage 间数据流
- [BUILD_ORDER_AND_ACCEPTANCE.md](BUILD_ORDER_AND_ACCEPTANCE.md)：整体里程碑及全流程验收
- [IMPLEMENTATION_STATUS.md](IMPLEMENTATION_STATUS.md)：每次完成后准确更新
- [STEP_IMPLEMENTATION_TRACKER.md](STEP_IMPLEMENTATION_TRACKER.md)：阶段完成情况与证据索引
- [examples/quant_discovery.yaml](examples/quant_discovery.yaml)：Step 02–05 管理模型配置示例，**非当前 CLI schema 或已运行生产配置**

## Step 03–05 的职责

- [Step 03 Primitives](steps/03_research_dimensions_and_primitives/SPEC.md)：可复用基础序列与有效性/血缘；私有中间节点不必全部落盘。
- [Step 04 Business Features](steps/04_business_features/SPEC.md)：按业务公式计算 lookback windows，保留各 family 合法参数组合；原始 [L2 spec](references/gov_bond_l2_feature_spec.md) 不变。
- [Step 05 Statistical Features](steps/05_statistical_features/SPEC.md)：在选定业务序列或 primitives 上计算所选 catch22/tsfeatures，交付质量、coverage 与 FeatureResult；Atlas/条件 baseline 延期，供后续发现模块按需消费。

业务 lookback、统计 profile window 与未来 impact horizon 分开；Step 03 已完整实现，Step 04/05 在 F07/F08、tick 元数据与 retrospective segment-summary 边界保持 PARTIAL。

## 数据字段参考

- [数据位置与已核验访问方式](data.md)：国债期货 L2 Parquet、交易日历、Python / DuckDB 与 LAN API 访问示例。

Parquet 行情文件仅保存在本地，不纳入 Git。复现样本核验前，需从已核验数据位置准备本地文件 `docs/references/part-0.parquet`；文件 SHA-256 以 schema JSON 和核验结果中的记录为准。

- [国债期货 L2 Schema](references/gov_bond_l2.schema.md)：Word 62 个业务字段与实际样例 66 列的映射、类型与使用限制。
- [机读 Schema](references/gov_bond_l2.schema.json)：字段顺序、物理类型、nullable、来源及文件 SHA-256。
- 本地 `part-0.parquet` 样本是 3,178,989 行的逐条五档 L2 快照，附带 4 个导入元数据字段；[样本核验结果](references/part-0.profile.json) 保存复现脚本、统计与 hash。配置示例按实际全大写字段映射；本次完成的日历与会话证据和全量接入限制见 Step 02 [结果](steps/02_data_onboarding/RESULTS.md)。

- [国债期货 POC 接入交付清单](steps/02_data_onboarding/DELIVERY.md)：复用源 schema，定义下游入口、行情/隔离表和冻结日历/会话规则。
- [Step 02 实施结果](steps/02_data_onboarding/RESULTS.md)：全 79 个月的产物、独立 consumer 验收、复现配置和研究限制。

## 最小验证流程

对于每个未完成模块：先跑该模块的 unit tests，再跑 stage integration tests；若模块读取时间序列，还需验证排序、会话、可用时间和防泄漏约束。Step 01/02 的真实测试及 CLI/全量验收证据已分别记录在实现文档中；未实现阶段不得标记为已测试。

Step 01 工作流引擎和 Step 02 数据接入的历史交付已完成。当前按执行 spec 接续管理扩展与 Step 02–05 计算闭环；新扩展和后续阶段的状态分别以最新执行记录为准，本文不作为验收通过证据。
