# Codex Implementation Task — Step 07: Regime Detector

**Milestone:** M4  
**Upstream dependencies:** Step 05 delivery and its explicit upstream FeatureResult refs; independent of Step 06.
**Scope:** implement only this stage, not downstream algorithms.

## Required reading

1. [`../../AGENTS.md`](../../AGENTS.md) — repository-wide rules.
2. [`../../COMMON_CONTRACTS.md`](../../COMMON_CONTRACTS.md) — strict data/time/provenance contract.
3. [`SPEC.md`](SPEC.md) — full stage design.
4. [`VERIFY.md`](VERIFY.md) — this stage's verifiable exit gate.
5. [`../../gov_bond_regime_discovery_spec.md`](../../gov_bond_regime_discovery_spec.md) — algorithm reference; SPEC pins dependency, timing and configuration details.

## What to build

1. Implement `regime_engine_v1` config parsing: versioned Gaussian HMM defaults, explicit overrides, strict validation and a frozen resolved config/hash. Resolve only the selected item/output refs from completed Step 05 delivery and its source results, without recomputing upstream work.
2. Integrate an independently requested Step 07 branch after Step 05. Never require Event artifacts or Step 06 success/config. No Event-to-Regime feedback or shared normalization state.
3. Implement session-aligned causal 3s sampling, independent rolling 30m/300-observation MAD normalization, zero-MAD/invalid-vector handling and clipping. Fit PCA only on training samples when configured dimensionality requires it.
4. Implement Gaussian HMM as the required v1 algorithm: default K=3, diag covariance, ten seeded initializations, 200 iterations, tol=1e-4 and configured persistent transition initialization. Record every attempt and select the best converged finite training likelihood.
5. Implement authorized trading-day walk-forward training (minimum 20, preferred 40, configurable refit/inference periods defaulting to one trading day), frozen intraday model parameters, model availability, centroid matching and versioned label lineage. Do not lower real-data gates to make a short fixture look like production evidence.
6. Implement causal forward filtering, complete probabilities, raw versus confirmed states, probability/margin/confidence, two-point confirmation and 9s minimum elapsed duration without backdating. Keep transitions distinct from Step 06 events.
7. Persist manifests, state/transition/episode tables and honest quality reports. Add checkpoints and deterministic replay with time/quality/source lineage checks. Distinguish implementation correctness from empirical health targets.

Do not implement the previous L1-first rules/KMeans/GMM/CUSUM design, Markov-Switching Regression, Kalman, automatic search, future-response evaluation, or retrospective smoothing in v1. Default values must come from the independent resolved regime config, not Event settings or backend implicit defaults.

## Input contract

Use the precise inputs declared in `SPEC.md`. Load upstream artifacts via manifest references. When a prerequisite stage is not yet implemented, **test with serialized fixture artifacts that obey the contract**, never with fake production success or untracked in-memory mocks.

## Required outputs

训练调度补充：两个周期字段默认整数 1，接受正整数；按 SPEC 的 scope 无关锚点生成 R/H 调度与模型计划有效期。实现日初 scheduled/planned_reuse/fallback 选择，skip_day 默认、use_previous 可选；回退最近已可用且获授权的旧模型，记录原因、实际年龄和过期天数并标 degraded。无合规模型才跳过，禁止盘中切换、未来模型或未来表现择优。

补充约束：按 SPEC 的冻结 audit 保守回放规则消费现有审计产物，不增加 audit 采集或补时间任务。scope 前执行完整状态回放或匹配 checkpoint 恢复，发布层支持承接 episode、可解析边界证据及独立的新开始/承接计数；发布裁剪不得重置计算状态。

Implement the stage's declared persistable output artifacts with stable IDs, `schema_version`, input hashes, `available_time` semantics where applicable, status and quality flags. Integrate with the common stage interface; artifact file formats can follow `SPEC.md` and shared contracts.

## Codex prompt (paste into Codex)

> Read AGENTS.md, COMMON_CONTRACTS.md, steps/07_regime_detector/SPEC.md, steps/07_regime_detector/IMPLEMENT.md and steps/07_regime_detector/VERIFY.md. Implement **only Step 07: Regime Detector** and dependencies strictly required to make its documented contract runnable. Create actual code and synthetic fixtures; add unit tests, an integration test and time-leakage or quality tests as applicable. Do not leave algorithmic stubs. Run tests, report exact command and results, update IMPLEMENTATION_STATUS.md with the true status, and stop before implementing the next stage.

## Exit criterion

Stage implementation is not complete until every item in [`VERIFY.md`](VERIFY.md) is checked by real automated tests or a documented reproducible CLI run; no manufactured test claims.

## 需求复核补充（2026-11-10；待实现）

- 接入现有 FeatureResult 的 value 与 audit 两类产物，验证精确版本/hash、真实合约/session/split、单位、有效性及 gap lineage。不能只读取有限数值而丢弃父级 KNOWN_SOURCE_GAP；检查 as-of 匹配记录至网格点的路径缺口，同时间有效值与缺口冲突按不可用处理。普通无更新与已知源缺口分开。
- 当前 Step 04/05 已有部分真实交付；整体 PARTIAL 不阻塞已选且已完成的合法结果。F07/F08 未完成项、retrospective 输出、未选指标都不得自动补算或替换。既有 audit 的历史版本只按其已支持契约读取，不以当前公式重解释旧结果。
- 实施先冻结输入适配、表 schema（类型/nullability/主键/错误映射）、配置和身份，再实现逐点纯状态机，最后接 Run/registry、持久化和 checkpoint。明确大表流式读取及资源预算超限的失败输出，不静默抽样。
- checkpoint 包含输入游标、配置/输入/代码身份及已发布输出边界；恢复拒绝身份不匹配。发布与 checkpoint 必须幂等，故障重试不重复 episode/trigger。数值容差随锁定后端记录，IDs、状态和时间必须精确一致。
- 未知 availability 按 SPEC 的 event_time 假设回放执行，标记沿 baseline/model 依赖传播，detected_time 保持 null，禁止在线有效性声明。真实输入选择和 max_feature_age 由冻结运行配置绑定，文档示例不是实际运行配置。

### 实施拆分与边界

1. 先完成所选 Step 05 交付及其上游结果适配、交易日/授权训练范围预检，再交付预处理和训练数据序列清单。
2. HMM 训练以连续有效 session 片段为独立序列；session、gap、split 边界不得产生跨界转移计数。传入序列 lengths 或等价边界，不能把所有训练日直接拼成一个序列。
3. 锁定 HMM 后端与版本，明确收敛判据、协方差下限在初始化和 EM 中的实际作用、有效样本/秩门槛及失败原因；通过固定小数据验证，不仅透传参数名。
4. 交付 walk-forward 调度与训练日志，再接 forward filter/确认状态机；模型发布失败或日初尚不可用按冻结的 skip_day/use_previous 策略处理，记录实际选择；没有合规模型时全天 MODEL_UNAVAILABLE。训练日计数必须基于有效向量，报告每天样本数、连续段长度和覆盖，不能用日历天数替代。
5. label matching 固定标准化特征顺序、距离度量和最优解平局规则；保留训练 profile 与距离，不将强制匹配当作经济状态稳定性证明。
6. 完成持久化/恢复与真实集成；分别记录软件正确性、20日训练门槛、统计健康目标，不能用小合成模型代替市场验收。

需求决策已闭环：以 SPEC 的“需求闭环”及边界补充为实施依据；未知可用时间假设回放与真实在线路径分别测试。后端版本锁、物理 schema 和容差是首个实施增量交付项，不是尚待用户决定的业务规则。
