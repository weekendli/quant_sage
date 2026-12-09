# Acceptance / Verification — Step 07: Regime Detector

**Important:** These are **tests to create and run**, not claims that tests or code already exist.

## Minimal test fixture

Serialized Step 05 delivery and source FeatureResult fixtures with multivariate persistent states, ambiguous transitions, seeded HMM fits, constant/zero-MAD dimensions, irregular arrivals, gaps/session boundaries, delayed/unknown availability and append-only future segments. Small fixtures must explicitly configure reduced training gates and must not be represented as 20-day market validation.

## Required acceptance checks

- [ ] 两个周期字段省略时补 1，接受正整数 2/5，拒绝 0、负数、true、字符串和浮点数。覆盖 R=H=1、R=H=5、H>R 的批次优先及 H<R 的未覆盖日；改变 scope 不改变调度锚点、模型选择和重叠点结果。
- [ ] skip_day 默认与 use_previous 分别验收：新模型失败/历史不足/过期/日初未就绪时，后者回退最近已可用且获授权旧模型（可超过计划有效期），记录实际 ref、原因、年龄、过期天数及 degraded；无合规旧模型才跳过。禁止未来模型、未来表现择优及盘中切换，split 禁止重训但允许旧模型推断时仍可复用/回退。

- [ ] 冻结现有 audit refs/hashes；未知审计可用时间使整次运行 research_only，沿用已有标记且派生时间为空，不新增 audit 字段或采集任务。已有可靠审计时间时验证迟到 gap 不提前生效；更新 audit 产生新版本且旧输出不变。未来 value 不变性测试固定 audit 快照。
- [ ] scope 从活动 episode 中途开始时，完整回放与匹配 checkpoint 恢复均与长 scope 的重叠状态一致；仅补 baseline 的实现不得通过。验证承接段原 ID/start_time、left_truncated、边界前证据可解析、scope 外 trigger 不重发、新开始率排除承接段、时长目标排除左截断段，以及 scope 末端裁剪不清除内部状态。

- [ ] Step 07 runs with no Step 06 artifacts/config; changing or failing events does not change regime identities/results. No task or data dependency on Step 06 is introduced.
- [ ] Selected item/output refs, order, source manifests and hashes resolve exactly; absent unselected features do not block. Missing/conflicting selected results fail without upstream recomputation.
- [ ] Versioned defaults and explicit overrides produce the expected frozen config/hash. All documented invalid field/range/algorithm/input combinations fail; backend defaults cannot override explicit initialization.
- [ ] Defaults match 3s, 30m/300, clip [-6,6], K=3/diag/10/200/1e-4, transition diagonal 0.95, confirmation >0.70 twice, duration 9s and trading-day history 20/40 with daily refit.
- [ ] Sampling honors session origin, availability and age. MAD uses [t-30m,t), excludes current point and handles warm-up/constant/changed zero-MAD dimensions exactly; clipping retains evidence and never manufactures finite scores using epsilon.
- [ ] Missing/stale/invalid vectors never produce fabricated probabilities or current labels; source gaps/session boundaries reset preprocessing, while ordinary chunk boundaries preserve state.
- [ ] PCA activates only above the configured dimension threshold, fits only training data, freezes loadings and reports unmet variance targets. State alignment uses a common feature space, not mismatched PCA axes.
- [ ] All seeded HMM attempts/convergence/likelihoods are recorded. The best converged finite fit is selected deterministically; all-failed/degenerate data return explicit unavailable status. Transition rows/probability vectors are normalized and numerical updates are stable.
- [ ] Training uses real trading-day calendars, minimum-history gates, model_scope and strictly past authorized observations. Model availability precedes inference; no full-sample fitting, intraday EM, holdout tuning or unauthorized holdout refit.
- [ ] Forward-filter probabilities match a hand-computed small HMM, sum to one and remain unchanged when future data are appended/modified. No Viterbi/smoothed values appear in online artifacts.
- [ ] Confidence thresholds/margins/ties, unknown initialization and raw versus confirmed states match SPEC. Two 3s grid points confirm at the second available observation, with no backdating; strict 0.70 boundary, candidate resets and actual elapsed 9s duration are tested.
- [ ] First confirmation, session/model resets and label permutation do not emit false market transitions. Regime transitions remain separate from Event shock/shift counts.
- [ ] Hungarian matching handles permuted model labels, records mapping/distances and starts new lineage on incompatible K/features; economic names are never assumed from numeric state IDs.
- [ ] Observed versus expected duration, P_kk=1, right-censored episodes, model/version boundaries and as-of summaries follow contract; unknown availability remains research_only with null detected_time.
- [ ] Quality reports state denominators, sample/day coverage, raw/confirmed occupancy, OOS likelihood and duration/transition/centroid evidence. Failed health targets are reported as degraded, not hidden by forced labels or path edits; no future-response claims.
- [ ] Empty/insufficient/constant/failed inputs produce schema-valid outputs and machine-readable reasons. Checkpoint/resume, partitioning and replay preserve outputs/IDs under pinned seeds and artifacts.
- [ ] A bounded real integration consumes existing Step 05 delivery and source artifacts without feature recomputation or Step 06. If fewer than 20 valid training days exist, report the true blocking evidence rather than claiming a trained market model.

## Required evidence in Codex completion report

- [ ] Exact command(s) actually run (including `pytest` selectors and CLI smoke test where applicable).
- [ ] Tests have passing assertions on actual serialized artifacts; no no-op implementations.
- [ ] Schema and provenance IDs verified, with sample artifact paths or manifest examples.
- [ ] Deterministic behavior under a pinned seed/config and recorded upstream snapshot.
- [ ] Error/empty-input paths explicitly tested and reported.
- [ ] Performance/resource characteristics or limits documented (streaming for data-heavy stages).
- [ ] `IMPLEMENTATION_STATUS.md` updated only after confirmation.

## Handoff / done definition

A downstream step may depend on this module **only after** its public artifact contract is stable and the above tests pass. Missing prerequisites may be represented by validated fixture artifacts while developing this module, but final integration must use real upstream outputs.

## 复核新增验证矩阵（待执行）

- [ ] 有限 value + 同时刻父 audit gap：必须不可判定；匹配记录到网格之间的 bridge gap 亦阻断；其他字段/合约缺口不误伤。
- [ ] 已完成所选结果可独立消费；上游整体 PARTIAL 与未选指标缺失不阻断；实际缺选中产物则预检失败。
- [ ] scope 截取、chunk 切分与恢复只改变发布范围，不改变共同授权历史下的共同点结果；session/split 边界另测。
- [ ] 每个数值表检查字段类型、nullability、主键、外键/成员引用与 hash；无信号空表仍具有完整 schema。
- [ ] 模拟输出提交前后崩溃，恢复不重复发布；改变输入或配置后恢复明确拒绝。
- [ ] 真实集成报告记录实际 refs/hashes、选中 item、采样频率与 age、有效/预热/无效计数和资源峰值；未运行的测试保持未勾选。

- [ ] HMM 训练多 session/gap 序列与独立 lengths 参考实现一致；跨边界不增加 transition counts。
- [ ] 20/19 个有效交易日边界、所有初始化失败、模型尚未 available、重训失败与 holdout 禁止回流分别测试；分别验证 skip_day 全天不可用与 use_previous 的合规旧模型回退；无合规模型时才统一输出 MODEL_UNAVAILABLE。

## 闭环决策验收（待执行）

- [ ] 未知 availability 按 event_time 假设回放，原时间不改写；行、baseline、model 的未知依赖传播至输出，detected_time=null；混合已知延迟输入仍受 available_time<=t 约束。
- [ ] 自然完成与右删失字段分离，删失不进入完成时长分布；方向/状态/峰值的平局和边界行为与 SPEC 一致。
- [ ] 19 个有效训练交易日真实输入仅验收 INSUFFICIENT_HISTORY；20 日另验证拟合条件。低门槛仅用于 synthetic fixtures。
- [ ] 已有旧模型但新模型失败/日初尚不可用：skip_day 全天 MODEL_UNAVAILABLE、概率为空、零 transition；use_previous 使用合规旧模型推断并标记 fallback。迟到模型不盘中启用。假设回放 model available_time=null，assumed_model_ready_time 单独保存。
- [ ] 每段第一点 posterior 与 start_probability×emission 手算一致；低置信度保留已确认态，无效点重置，回到原态清空候选。
