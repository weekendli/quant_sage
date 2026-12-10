# Step 06 — Event Detector

规格版本：`event_engine_v1`。本次仅更新需求，尚未实现或运行。

算法依据：[国债期货事件发现规范](../../gov_bond_event_detection_spec.md)。本文明确其在 features 计算后的集成、参数、输入选择与产物契约；此前 extreme/surprise/divergence/change_point 路线图不再作为首版要求。

## 目标与范围

```text
Step 03/04/05 已计算并持久化的选定 FeatureResult
  → 配置选择 feature 子集 → 1s 因果采样
  → Robust Z / MAD → Point Shock
                   → CUSUM(Z) → Persistent Shift
  → EventState + 原始 triggers + event episodes
```

首版只实现 Robust Z/MAD 与以 Robust Z 为输入的 CUSUM，分别识别单点异常和持续偏移，共享一次标准化。不直接检测原始 L2 列，不改写业务公式，不要求全部 432 个 features 或完整 Atlas/条件 baseline。按实际选择依赖 Step 04 业务结果、Step 03 已注册的单快照 FeatureResult 或 Step 05 trailing 标量结果；业务输入不强制先运行 Step 05。

暂不实现 surprise、divergence、离线变化点、跨因子确认、regime 分类、经济含义解释、未来收益验证、自动参数搜索或 3s 辅助采样。初始参数是统一 baseline，不声称已验证最优。Events 与 regimes 默认并行，不建立反向依赖。

## 输入选择与执行

- 使用冻结 `feature_set_ref` + 显式 `item_id` 白名单选择具体组合，不按 family 自动展开 space/size/lookback。多输出统计 item 必须指定唯一数值 `output_name`。
- 冻结解析后的 Feature ref/version/hash、输出列、单位、direction、业务 lookback L、统计窗口 W（若有）、上游采样/评估步长和质量规则，不依赖显示别名。
- `input_run_refs` 限定上游已完成结果，按 instrument/date/scope 解析为验证过的具体 FeatureResult/artifact refs 与 hashes。冲突结果不得静默择一。
- 首版 `missing_dependencies: error`：缺结果、语义不明确或 coverage 不足，执行前报告具体 item/分区，不在事件任务中触发上游重算。行级 NA 按下述规则处理，不能与缺产物混淆。
- 只处理白名单列；未选 feature 不计算、不阻塞本步。未配置/未启用 event_engine 时原 features 工作流独立完成，显式请求时才执行 Step 06。
- 每项可选 robust_z、cusum 或两者；只选 cusum 时仍在内部计算 Robust Z。禁止使用完整 session 回顾画像、未来峰值或未来 impact H。

## 配置与初始参数

以下是**待实现的配置契约**，不是当前 CLI 已支持的 schema。示例 refs 必须替换为真实冻结引用；items 是已计算集合的子集，不修改上游 FeatureSet。

```yaml
event_engine:
  schema_version: event_engine_v1
  enabled: true
  feature_set_ref: example_computed_features@1
  input_run_refs: [example_completed_feature_run]
  split_ref: example_frozen_split@1
  scope:
    instruments: [T2503]
    start: '2025-01-09T00:00:00+08:00'
    end: '2025-01-11T00:00:00+08:00' # exclusive；仅为示例
  missing_dependencies: error
  availability_mode: research_only
  unknown_availability_policy: event_time_replay
  sampling:
    interval: 1s
    grid_origin: session_start
    alignment: backward_asof
    max_feature_age: 5s # 示例；必须按输入频率显式审定，不是算法推荐值
    on_gap: reset
    on_session_boundary: reset
  robust_z:
    baseline_window: 5m
    min_obs: 100
    scale: MAD
    scale_multiplier: 1.4826
    event_threshold: 3.0
    strong_event_threshold: 4.0
    mad_zero_policy: discrete_change
  cusum:
    input: robust_z
    k: 0.5
    h: 5.0
    reset_threshold: 0.5
    reset_duration: 3s
  items:
    - item_id: size_cost
      direction: upper
      detectors: [robust_z, cusum]
    - item_id: coverage_stress
      direction: lower
      detectors: [robust_z, cusum]
    - item_id: obi_broad
      direction: two_sided
      detectors: [robust_z, cusum]
    # trailing 统计标量也可显式选择，例如：
    # - item_id: price_dispersion
    #   output_name: stat.std
    #   direction: upper
    #   detectors: [robust_z, cusum]
```

首版统一算法参数，不做逐因子阈值优化；direction 必填。推荐 spread/size_spread/volume_to_depth 为 upper，min_coverage/depth 为 lower，OBI/WOBI/capacity_imb/active_flow_imb/不对称成本/mid_move 为 two_sided；flow_impact_eff 按其具体定义显式选择。

校验拒绝空/重复选择、未知 item/output、非数值或 retrospective 输入、非法 direction/detectors、非正窗口/采样/时效、非正整数 min_obs、窗口网格容量小于 min_obs、非正 event 阈值、strong 阈值小于 event 阈值、k<0、h<=0、reset_threshold<0、非正 reset_duration 及两个 detector 的采样不一致。算法缺省值按上述初始参数补齐，冻结配置保存所有有效值/hash。

## 因果采样与 Robust Z/MAD

1. 状态按真实 instrument × session × feature/output 独立维护，网格从 session 起点对齐，每个网格最多更新一次，不按原始快照到达次数累积。
2. 网格 t 仅取 event_time<=t 且当时已 available 的最近有效 feature，限制 max_feature_age；不能未来插值、跨 session 填充或越过无效记录取旧值。迟到数据不倒写已发布事件。未知 available_time 时仅作 research_only，不能假定等于 event_time 或声称真实在线 detected_time。遵循 [Common Contracts](../../COMMON_CONTRACTS.md)。
3. 将参考文档窗口右端明确为 **[t-5m, t)**，排除当前点：m=median(x_i)，MAD=median(|x_i-m|)，scale=1.4826×MAD，Z=(x_t-m)/scale。先判定再加入当前有效值，避免 shock 稀释自身 baseline。
4. 至少 100 个有效历史网格点后判定；session 开始后不足完整 5m 但达到 min_obs 可开始检测。100 行原始快照不等于 100 秒。合法 as-of 持有值可占多个网格，但保存 input age/上游输出标识，不声称这些点统计独立；低频统计输出超时不可无限填充。
5. 源缺口、stale、NA/非有限/无效输入、session/split 切换：输出不可判定，不能当 normal 或 0；终止当前 episode 并标记原因，清空 baseline/CUSUM/恢复计时，重新预热。普通批次/文件边界不触发 reset。不重新聚合区间量或随意补零。
6. MAD>0：upper 为 Z>=3，lower 为 Z<=-3，two_sided 为 |Z|>=3；strong 使用同方向阈值 4，包含等号。强度 normal/event/strong，不隐含新增阈值 6。
7. MAD=0 且 x_t=m：Z=0；不同则 Z=null，按 direction 判断 DISCRETE_CHANGE，强度记录 |x_t-m| 与原单位。不除 epsilon、不生成 infinity、不送入 CUSUM；暂停其累积，清零恢复计时，不能视为恢复。当前有效原值仍加入 baseline。

分别记录业务 L、统计 W、detector baseline 5m 和采样 1s。scope 前预热数据只可读取同一合法 session/split 内授权历史，不对 scope 外输出事件；无合法历史则从零预热。固定初始参数无需全样本拟合，后续校准只用授权 train/development，冻结后不得因 holdout/未来数据改阈值。

## CUSUM、恢复与联合状态

初始 S+=S-=0，状态 NORMAL，每个有效 Z 更新：

```text
S+ = max(0, S+ + Z - k)
S- = min(0, S- + Z + k)
```

upper 仅启用正支，lower 仅负支，two_sided 两支。S+>=h 或 S-<=-h 进入 CHANGED，保存触发方向，不立即 reset、不每秒新增独立事件。CHANGED 中继续记录累积量/峰值，连续有效网格满足 |Z|<0.5，且从首个恢复点起至少经过 3s，才结束 episode、清零两支并重新武装。等于 0.5 不算恢复；缺失不能计入恢复时长。双支同时越阈值按超阈程度较大者归属，平局取正支，规则固定进版本。

| 配置方向上的 point flag | CUSUM CHANGED | EventState |
|---|---|---|
| false | false | NORMAL |
| true | false | POINT_SHOCK |
| false | true | PERSISTENT_SHIFT |
| true | true | STRONG_STRUCTURAL_EVENT |

`strong_event_flag`（阈值 4）与 STRONG_STRUCTURAL_EVENT（point 阈值 3 + CHANGED）不同。DISCRETE_CHANGE 单独输出；预热/无效点保存 status，不冒充 NORMAL。未启用的 detector 不产生对应 flag。

## 输出、episode 与可复现

产物均遵循公共 manifest、schema_version、时间/质量/lineage 契约：

- **DetectorManifest / registry**：有效配置/hash、解析后的 Feature/FeatureResult refs、输入 hashes、scope/split、算法/依赖版本、采样/方向/重置规则。rolling baseline 在本步计算，不依赖 Step 05 尚未交付的 BaselineModels。
- **DetectorScoreTable（Parquet）**：instrument/session、feature/output、event_time/available_time/detected_time、value、baseline_median/MAD、robust_z、S+/S-、point/strong/discrete flags、方向/联合状态、有效历史数、input age、status/quality_flags、输入行引用。
- **EventTriggerTable + EventEpisodeTable（Parquet）**：稳定 event_id/detector_id、feature_family/ref、instrument/session、event_type/direction、start_time/trigger_time/detected_time/end_time、peak_time/robust_z_peak/cusum_peak、duration_ms、strength/confidence、baseline/sampling/版本、结束原因、原始 triggers 成员引用及 lineage。
- **EventQualityReport**：逐 feature 有效/预热/无效数、有效交易覆盖时长、trigger/episode 数、events/hour/session/day、事件间隔/聚集度、完成 episode 的 duration 分布；无信号也输出合法空表和报告。

连续同向 point/discrete triggers 组成一个 episode，首个有效非触发点结束；CUSUM episode 按恢复状态机结束。去重键包含 instrument/session/feature/output/detector/direction，不合并不同 features。联合状态只保存共享证据，不额外计一套独立事件；状态升级不新增同一 CUSUM episode。首版不引入额外 cooldown/minimum_duration 或事后跨 gap 合并。

trigger_time 是触发网格的行情时间；已知 availability 时 detected_time 不早于所有输入可用及判定证据时间。start_time 不回填成未经在线判定的历史结构变化起点。开放 episode 的 end_time/duration=null；最终峰值/时长仅作带 as-of 的更新或事后摘要，不回写当时信号。scope 末尾仍活动时标记右删失，不声称自然恢复。research_only 无可靠 detected_time 时保持 null 并标记原因。

未校准 confidence=null，不把 Z 当 Gaussian probability。无正常期标签/人工确认变化时，FAR/detection delay 报 unavailable 及原因，不把 events/hour 直接称 FAR，不把 trigger 数当独立样本数。

流式读取选定列，checkpoint 保存 baseline 队列、CUSUM、恢复计时和开放 episode。相同配置/输入 hash 的重跑、分块与恢复产生相同触发和稳定 IDs；参数或输入变化创建新身份，不覆盖旧事件、不影响上游 FeatureResult 缓存。

## 验收与依赖

见 [VERIFY.md](VERIFY.md) 和 [IMPLEMENT.md](IMPLEMENT.md)。本次需求更新不改变实现完成状态。

**前置**：按选择消费 03/04/05 的真实结果；**后续消费者**：08，与 07 默认并行。

## 需求闭环：回放与上游质量（2026-11-10）

用户确认：未知 availability 的 `research_only` 输入允许按 event_time 假设回放。冻结 `unknown_availability_policy: event_time_replay`，manifest 与受影响行标记 `availability_unverified`、`event_time_assumed_replay`；源 available_time 不改写，派生 available_time/detected_time 在无法核实时保持 null。假设时钟只用于回放排序、as-of 和历史截止，不是实际可用时间证明，禁止在线有效性或可交易性声明。已知 available_time 的行仍必须满足 available_time<=网格 t；缺失者按 event_time<=t 选择。任何历史 baseline 或模型训练依赖含未知 availability，标记须传递到受影响的输出，不能因当前行已知而解除。

同时检查 value 与父 audit、相关字段的 source-gap lineage；as-of 路径 `(matched_time,t]` 上已知缺口及同时间 value/gap 冲突均不可越过。普通无更新不等于缺口。已有合法所选结果不受上游整体 PARTIAL 阻塞；缺产物与行级无效分别报告。中位数采用排序中间值，偶数取中间两数均值；MAD 同样处理。

这次闭环不批准实际运行的 feature 选择或时效参数；refs、scope、split、max_feature_age 仍须显式冻结，示例不可直接冒充真实绑定。软件实现与测试仍待交付。

### 事件状态与结束端点

- point/discrete 每个触发网格各记一个 trigger，分别按类型及方向组成 episode；反向或类型改变在当前有效网格结束旧段并开始新段，不合并两个类型。CUSUM 仅 NORMAL→CHANGED 时记一个 trigger，CHANGED 内反向越阈不新增或改写触发方向；两支累积值仍保存，恢复后才能触发新段。
- MAD=0 且变化时，point/strong flags=null、联合 EventState=null，status=DISCRETE_CHANGE；discrete_flag 按配置方向判定。CUSUM 保留已有状态/累积和开放段，标记 suspended，恢复计时清零。只启用 cusum 时保存离散诊断但不发布 discrete trigger/episode。未启用的 detector flags=null；派生联合状态时按未激活处理，不伪称该 detector 已判定正常。
- 有效非触发或反向点在当前网格结束旧 point/discrete 段；CUSUM 在满足恢复条件的当前网格结束，结束后当前联合状态使用 NORMAL 分支，不在同一网格重新武装触发。自然结束 duration=end_time-start_time。
- gap/session/split/scope 中断为右删失：end_time/duration=null，另存 censor_time、last_valid_time、observed_duration 与 reason；自然完成时长分布排除删失段。峰值只在对应证据可估时更新，平局取最早时间。
- rates 按 detector 单独统计：可判定网格槽与 scope/session 交集时长为分母；CUSUM suspended 不计可判定时长。事件总数按 episode 计算并另列 trigger 数，不把联合状态再算一次。

### 冻结 audit 的保守回放规则

- 复用现有 value/audit 产物，不新增 audit 字段、采集流程或历史时间重建任务。运行开始时冻结所消费 audit 的 refs/hashes，与 value 一起进入运行身份；运行及恢复期间不得换成最新 audit。
- audit 证据已有可靠 available_time 时，仅在该时间不晚于当前判定网格时参与判断。不得用缺口覆盖区间的起点、文件修改时间或离线生成时间冒充证据的历史可用时间。
- 所消费 audit 不能证明历史可用时间时，整次运行保守限定 research_only，复用 availability_unverified、event_time_assumed_replay 标记，所有输出及其 baseline/model 依赖继承标记，派生 available_time/detected_time 保持 null。按冻结快照中已有的缺口覆盖区间执行质量屏蔽；这是事后质量约束下的假设回放，不声称当时已知缺口。无缺口记录也不据此证明当时质量证据完备。
- 新增或修订 audit 必须冻结为新输入身份并产生新版本结果，保留旧产物，不倒写已发布信号。同一快照下保持可复现；更换 audit 快照后，不承诺历史结果不变。未来 value 的因果不变性测试须保持所消费 audit 快照不变。

### scope 截取与完整状态预热

- scope 只控制发布范围，不是状态 reset 边界。首个输出网格之前，必须从同一授权 session/split 的确定性 reset 边界按时间顺序完整回放，或从身份与输入前缀一致、位于该网格之前的 checkpoint 恢复后继续回放；不能只补齐 rolling baseline 窗口。记录实际回放起点、边界原因及 checkpoint 引用。无足够授权历史时从合法起点重新预热并显式报告覆盖限制，不宣称与拥有更多授权历史的运行等价。
- 预热必须执行全部逐点状态更新，包括 baseline、CUSUM/恢复计时或 HMM posterior/确认候选、已确认状态、开放 episode、峰值及未知 availability 依赖传播。Step 07 仍遵守推断日日初模型检查；scope 从盘中开始也不得绕过检查或启用迟到模型。
- 共同输入、模型和授权历史下，长短 scope 的重叠网格状态及触发决定必须一致。逻辑 trigger/episode ID 不包含仅用于发布的 scope 起止；配置/产物身份仍记录 scope。scope 末尾仅对输出视图标记右删失，不清除可继续运行的内部状态。
- 在 scope 前已开始且与 scope 相交的 episode 输出承接行，保留原 ID/start_time，标记 left_truncated=true；其余段标记 false。scope 前 trigger/transition 不在本次明细表重发；成员引用须使用可解析的既有产物，或在本次 episode 行保存边界前证据摘要（原触发/确认时间、状态、方向及输入引用），不留下指向未发布行的悬空外键。报告分开列出 scope 内新开始段数与承接段数；事件发生率仅计 scope 内新开始段，时长健康目标排除左截断段。未在 scope 内结束的段继续按右删失规则输出。
