# Codex Implementation Task — Step 06: Event Detector

**Milestone:** M4  
**Upstream dependencies:** selected persisted FeatureResults from Step 03/04/05; Step 05 is not mandatory for business-only input.
**Scope:** implement only this stage, not downstream algorithms.

## Required reading

1. [`../../AGENTS.md`](../../AGENTS.md) — repository-wide rules.
2. [`../../COMMON_CONTRACTS.md`](../../COMMON_CONTRACTS.md) — strict data/time/provenance contract.
3. [`SPEC.md`](SPEC.md) — full stage design.
4. [`VERIFY.md`](VERIFY.md) — this stage's verifiable exit gate.
5. [`../../gov_bond_event_detection_spec.md`](../../gov_bond_event_detection_spec.md) — algorithm reference; `SPEC.md` pins integration and causal boundary details.

## What to build

1. Implement and validate the `event_engine_v1` config from SPEC: explicit frozen FeatureSet item/output selection, upstream Run/result/artifact resolution, scope/split, per-item direction and detector selection. Missing upstream results fail before execution; do not recompute upstream features.
2. Add an explicitly requested post-feature Step 06 task using verified persisted results. Stream only selected columns; preserve the ability to complete features without requesting events. Do not broaden the previous Step 02–05 execution scope implicitly.
3. Implement causal session-aligned 1s sampling and rolling Robust Z/MAD with the specified 5m/100-observation initialization, thresholds 3/4, and discrete-change handling at MAD=0.
4. Implement directional CUSUM on the same Z stream (k=0.5, h=5), CHANGED state and continuous 3s recovery below |Z|=0.5; no immediate alarm reset. Implement the joint states without counting them as additional independent events.
5. Persist DetectorManifest, score/trigger/episode tables and quality report, with full time/availability/quality semantics and source feature pointers. Follow SPEC episode/rearm rules; no extra cooldown or cross-factor merge in v1.
6. Support bounded reading, deterministic replay and checkpoints across chunks; validate synthetic artifacts and a small real upstream subset. Report event rates and completed durations without inventing confidence, false-alarm labels or detection delay.

Do not implement surprise/divergence, offline change-point analysis, regimes, future outcomes, automatic calibration/search, or upstream feature formula changes in this stage. This document describes work to implement, not an existing runtime capability.

## Input contract

Use the precise inputs declared in `SPEC.md`. Load upstream artifacts via manifest references. When a prerequisite stage is not yet implemented, **test with serialized fixture artifacts that obey the contract**, never with fake production success or untracked in-memory mocks.

## Required outputs

补充约束：按 SPEC 的冻结 audit 保守回放规则消费现有审计产物，不增加 audit 采集或补时间任务。scope 前执行完整状态回放或匹配 checkpoint 恢复，发布层支持承接 episode、可解析边界证据及独立的新开始/承接计数；发布裁剪不得重置计算状态。

Implement the stage's declared persistable output artifacts with stable IDs, `schema_version`, input hashes, `available_time` semantics where applicable, status and quality flags. Integrate with the common stage interface; artifact file formats can follow `SPEC.md` and shared contracts.

## Codex prompt (paste into Codex)

> Read AGENTS.md, COMMON_CONTRACTS.md, steps/06_event_detector/SPEC.md, steps/06_event_detector/IMPLEMENT.md and steps/06_event_detector/VERIFY.md. Implement **only Step 06: Event Detector** and dependencies strictly required to make its documented contract runnable. Create actual code and synthetic fixtures; add unit tests, an integration test and time-leakage or quality tests as applicable. Do not leave algorithmic stubs. Run tests, report exact command and results, update IMPLEMENTATION_STATUS.md with the true status, and stop before implementing the next stage.

## Exit criterion

Stage implementation is not complete until every item in [`VERIFY.md`](VERIFY.md) is checked by real automated tests or a documented reproducible CLI run; no manufactured test claims.

## 需求复核补充（2026-11-10；待实现）

- 接入现有 FeatureResult 的 value 与 audit 两类产物，验证精确版本/hash、真实合约/session/split、单位、有效性及 gap lineage。不能只读取有限数值而丢弃父级 KNOWN_SOURCE_GAP；检查 as-of 匹配记录至网格点的路径缺口，同时间有效值与缺口冲突按不可用处理。普通无更新与已知源缺口分开。
- 当前 Step 04/05 已有部分真实交付；整体 PARTIAL 不阻塞已选且已完成的合法结果。F07/F08 未完成项、retrospective 输出、未选指标都不得自动补算或替换。既有 audit 的历史版本只按其已支持契约读取，不以当前公式重解释旧结果。
- 实施先冻结输入适配、表 schema（类型/nullability/主键/错误映射）、配置和身份，再实现逐点纯状态机，最后接 Run/registry、持久化和 checkpoint。明确大表流式读取及资源预算超限的失败输出，不静默抽样。
- checkpoint 包含输入游标、配置/输入/代码身份及已发布输出边界；恢复拒绝身份不匹配。发布与 checkpoint 必须幂等，故障重试不重复 episode/trigger。数值容差随锁定后端记录，IDs、状态和时间必须精确一致。
- 未知 availability 按 SPEC 的 event_time 假设回放执行，标记沿 baseline/model 依赖传播，detected_time 保持 null，禁止在线有效性声明。真实输入选择和 max_feature_age 由冻结运行配置绑定，文档示例不是实际运行配置。

### 实施拆分与边界

1. 输入解析与预检：区分缺产物错误和有产物但行级无效；输出所选/未选 inventory 与覆盖。
2. 采样/标准化：独立测试历史窗口端点、偶数样本中位数、预热、gap、离散变化以及同一网格只更新一次。
3. 状态机：点事件、离散事件、CUSUM 分开维护，联合状态只派生展示。按 SPEC 已冻结的反向触发、离散点暂停和自然结束/删失端点编码。
4. 表与报告：逐表定义 trigger 粒度、episode 成员、原单位 strength 与 Z/CUSUM 峰值字段，避免混用不可比较单位；报告分母仅用可判定交易网格，并单列预热和无效。
5. 持久化/恢复与真实子集集成；不把事件数量或阈值作为预测效果验收。

待细化的 schema 决策必须在实现首个增量落为版本化契约，不能留给不同后端各自解释。

需求决策已闭环：以 SPEC 的“需求闭环”及边界补充为实施依据；未知可用时间假设回放与真实在线路径分别测试。后端版本锁、物理 schema 和容差是首个实施增量交付项，不是尚待用户决定的业务规则。
