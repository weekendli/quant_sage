# Acceptance / Verification — Step 06: Event Detector

**Important:** These are **tests to create and run**, not claims that tests or code already exist.

## Minimal test fixture

Serialized upstream Feature/FeatureResult manifests with exact output refs and timestamps: constant/discrete values, known positive and negative shocks, moderate persistent shifts, recovery sequences, irregular arrivals, gaps, delayed/unknown availability, and session/split boundaries. Include a multi-output trailing statistical item and an unselected item whose results are absent.

## Required acceptance checks

- [ ] 冻结现有 audit refs/hashes；未知审计可用时间使整次运行 research_only，沿用已有标记且派生时间为空，不新增 audit 字段或采集任务。已有可靠审计时间时验证迟到 gap 不提前生效；更新 audit 产生新版本且旧输出不变。未来 value 不变性测试固定 audit 快照。
- [ ] scope 从活动 episode 中途开始时，完整回放与匹配 checkpoint 恢复均与长 scope 的重叠状态一致；仅补 baseline 的实现不得通过。验证承接段原 ID/start_time、left_truncated、边界前证据可解析、scope 外 trigger 不重发、新开始率排除承接段、时长目标排除左截断段，以及 scope 末端裁剪不清除内部状态。

- [ ] Config selects only exact frozen item/output refs; unselected missing features do not block or run. Business-only input does not require Step 05. Multi-output selection resolves exactly one scalar.
- [ ] Missing/ambiguous upstream results, unsupported inputs and illegal/duplicate/empty config fail before execution, without scheduling upstream work. Row-level NA remains distinguishable from missing artifacts.
- [ ] Default resolved parameters match SPEC (1s, 5m, 100, MAD×1.4826, 3/4, CUSUM 0.5/5, recovery 0.5/3s), and config hashes include selection, refs, direction and all effective rules.
- [ ] Robust Z matches hand-computed median/MAD on [t-5m,t), including exclusion of the current point, min_obs warm-up and exact inclusive positive/negative threshold boundaries.
- [ ] upper/lower/two_sided filter both point triggers and CUSUM branches correctly; MAD=0 yields Z=0 for unchanged values and a directional discrete change with finite raw strength and null Z otherwise. It never fabricates infinity or feeds an undefined Z into CUSUM.
- [ ] CUSUM recurrence matches hand-calculated sequences; moderate shifts can trigger without a point shock. An alarm does not reset immediately or generate repeated episodes.
- [ ] Recovery requires continuous valid |Z|<0.5 for at least 3s measured from the first recovery timestamp; equality, renewed deviation and invalid/discrete points do not count as recovery.
- [ ] Four joint states, strong flag at 4 versus structural state at 3 plus CHANGED, and optional detector selection match SPEC; joint states do not add independent event counts.
- [ ] Irregular arrival bursts cause at most one update per 1s grid; backward-asof respects availability and max age. Grid origin is session_start, not Run start; low-frequency statistics cannot be filled indefinitely.
- [ ] Stale/invalid data, gaps and session/split boundaries terminate episodes with reasons and reset/warm up state. Ordinary chunk/file boundaries preserve state. Unknown availability remains research_only with null detected_time.
- [ ] Known delayed inputs never produce detected_time before all trigger evidence is available. Future/holdout mutation leaves past scores and triggers unchanged; late arrivals do not rewrite published history.
- [ ] Consecutive same-direction point/discrete triggers form deterministic episodes, CUSUM follows recovery, unrelated features remain separate, and scope-end open episodes are right-censored. Historical signal snapshots never contain final peaks or durations.
- [ ] Constant/no-signal and empty valid input yield schema-valid empty event outputs with quality evidence; insufficient/invalid observations are not reported as NORMAL. No Gaussian confidence or unsupported FAR/delay is emitted.
- [ ] Replay, chunking and checkpoint/resume produce equivalent scores/triggers/IDs; changed input/parameters create distinct identities and leave upstream results unchanged.
- [ ] A small integration run consumes actual previously computed selected FeatureResults, verifies artifact hashes and lineage, and shows both selected and unselected inventory without recomputing the feature pack. Report true observations without claiming scientific validity.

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

## 闭环决策验收（待执行）

- [ ] 未知 availability 按 event_time 假设回放，原时间不改写；行、baseline、model 的未知依赖传播至输出，detected_time=null；混合已知延迟输入仍受 available_time<=t 约束。
- [ ] 自然完成与右删失字段分离，删失不进入完成时长分布；方向/状态/峰值的平局和边界行为与 SPEC 一致。
- [ ] point/discrete 每点 trigger 与 CUSUM 单次入态 trigger 粒度正确；反向/type 切换分段，CUSUM 活动中反向不另开段。
- [ ] 零 MAD 变化保留/暂停 CUSUM，联合状态和 point flags 为空，恢复计时清零；cusum-only 不发布离散事件。
