# Step 07 — Regime Detector

规格版本：`regime_engine_v1`。本文为待实现需求，不表示算法或配置已支持。

依据：[国债期货 Regime Discovery 规范](../../gov_bond_regime_discovery_spec.md)。首版采用 Gaussian HMM；旧版 L1 规则优先、KMeans/GMM 先行、HMM 可选和 CUSUM 转移检测不再作为本步要求。

## 1. 位置、目标与正交关系

```text
Step 05 特征/统计结果交付（携带 Step 03/04 来源与结果引用）
  ├─ Step 06 event_engine：1s → Robust Z/MAD + CUSUM → Events
  └─ Step 07 regime_engine：3s → 独立标准化 → Gaussian HMM → Regimes
       两个分支并行、正交，无相互依赖
                       ↓
                 下游解释/现象研究
```

Step 07 在 Step 05 之后独立消费已计算结果，Step 06 的结果、配置、阈值或执行状态均不是前置。Event 表示短期异常，Regime 表示持续统计状态，transition 不要求伴随 event。两者可分别选择 feature 子集、分别执行和失败重试，禁止同次任务内相互反馈。参考文档“在 Event Engine 之上”及查询邻近事件的表述在本阶段不形成依赖；Event+Regime 的关联由下游显式进行，未来 ±10s 关联只能用于事后研究。

本步输出统计状态候选，不预设经济含义或预测能力。首版只有 `algorithm: gaussian_hmm`；Markov-Switching Regression、Kalman、自动 K/feature/采样搜索、多尺度和离线平滑扩展均延期。Gaussian HMM 自带 Markov 转移，不等于另行实现 Markov-Switching Regression。

## 2. 输入与独立配置

读取 Step 05 已完成交付及其冻结的上游 FeatureResult refs，可组合原单位业务水平与 trailing 统计标量；不强制把业务值替换成 catch22 形态量。选择具体 item/output，不直接消费原始 L2，不展开全部 432 个 factors。禁止完整 session 回顾画像和未来收益标签。Step 05 尚未交付的条件 BaselineModels 不作为前置，Regime 自行维护 30m normalization。

以下 YAML 为目标配置契约，refs/items 是示例，提交前须替换为真实冻结引用。独立配置根为 `regime_engine`，不继承 `event_engine` 的默认参数、输入选择或 normalization 状态。

```yaml
regime_engine:
  schema_version: regime_engine_v1
  enabled: true
  algorithm: gaussian_hmm
  feature_set_ref: example_computed_features@1
  step05_run_refs: [example_completed_step05_run]
  split_ref: example_frozen_split@1
  scope:
    instruments: [T2503]
    start: '2025-01-09T00:00:00+08:00'
    end: '2025-01-11T00:00:00+08:00' # exclusive；示例
  missing_dependencies: error
  availability_mode: research_only
  unknown_availability_policy: event_time_replay
  features:
    - {item_id: spread_3s}
    - {item_id: coverage_d2_q50_3s}
    - {item_id: obi_d1_3s}
    - {item_id: capacity_d2_q50_3s}
    - {item_id: active_flow_3s}
    - {item_id: walk_asym_q50_3s}
    - {item_id: volume_pressure_3s}
    - {item_id: flow_impact_3s}
    # 多输出 trailing 统计 item 还必须指定 output_name
  sampling:
    interval: 3s
    grid_origin: session_start
    alignment: backward_asof
    max_feature_age: 5s # 示例时效；须按输入频率审定
    on_gap: reset
    on_session_boundary: reset
  normalization:
    method: robust_z
    baseline_window: 30m
    min_obs: 300
    scale_multiplier: 1.4826
    mad_zero_policy: invalidate_changed_dimension
    clip: {lower: -6, upper: 6}
  pca:
    enabled_if_features_gt: 12
    explained_variance_target: 0.85
    max_components: 6
  hmm:
    n_states: 3
    covariance_type: diag
    n_init: 10
    max_iter: 200
    tol: 0.0001
    random_seed: 42 # 本集成选择的可复现默认值
    min_covar: 0.001 # 本集成选择的数值稳定默认值，需冻结实现语义
  transition_initialization:
    self_transition: 0.95
    start_probability: uniform
  transition_confirmation:
    probability_threshold: 0.70
    consecutive_points: 2
  regime_confidence:
    uncertain_below: 0.60
    confident_above: 0.75
    strong_above: 0.90
  minimum_regime_duration: 9s
  training:
    minimum_history_trading_days: 20
    preferred_history_trading_days: 40
    refit_every_trading_days: 1 # 默认 1；可配置为正整数
    inference_trading_days: 1 # 默认 1；模型计划覆盖的交易日数
    walk_forward: true
    model_scope: instrument
    on_model_unavailable: skip_day # 可选 use_previous，允许日初回退旧模型
  quality:
    minimum_occupancy: 0.05
    median_duration_target: 15s
```

参数解析顺序为：`schema_version + algorithm` 的版本化默认配置 → 用户显式覆盖 → 类型/约束校验 → 冻结完整有效配置和 hash。上述默认值可以通过独立配置修改；training.refit_every_trading_days 与 training.inference_trading_days 均默认整数 1，可独立配置为正整数，拒绝零、负数、布尔值、字符串及浮点数，不静默转换。training.on_model_unavailable 支持 skip_day（默认）与 use_previous。缺少输入 refs/scope/时效等必要绑定不能靠算法缺省值猜测。禁止未知字段、未知算法、自动切换算法或静默忽略参数。所有有效参数、后端版本、feature 顺序、输出列、refs/hashes、训练区间、日历/单位/时间规则进入模型身份和缓存键；修改 regime 配置不使 Step 06 或上游缓存失效。

推荐选择 6–12 个低冗余变量；八项代表值对应参考文档的 spread、coverage、OBI、capacity imbalance、active flow、walk asymmetry、volume/depth 和 impact。不强制选择语义尚未明确或没有结果的 F07/F08；用户须显式换为已有合法项，禁止自动替换。未选择的 features 不参与或阻塞。缺选中结果/训练 coverage 时报告 item/日期/原因，不暗中补算上游。冻结向量顺序及单列输出，重复/非数值/retrospective/未知输出或冲突结果报错。

配置校验至少覆盖：正采样/窗口/age/迭代次数/时长、min_obs 为正整数且不超过窗口网格容量、K>=2、n_init>=1、tol/min_covar>0、diag 为首版支持的 covariance、概率范围及 confidence 阈值顺序、clip lower<upper、PCA 方差目标 (0,1] 与合法维数、minimum_history<=preferred_history、训练有效样本量和特征秩。不同 K 的转移初始化须自动按明确公式生成，不能沿用固定 3×3 矩阵。

## 3. 采样、标准化与 PCA

- 按真实合约、session 起点对齐 3s 网格，使用 event_time<=t 且当时已可用的值做 backward-asof，限制每列 age；不未来插值、不跨 session 填充、不越过无效记录取旧值。迟到值不倒写已发布状态。未知 availability 保持 research_only，不假设等于 event_time。
- 每列独立计算过去 **[t-30m,t)** 的 median/MAD：Z=(x-median)/(1.4826×MAD)，排除当前点，先推断再接纳当前值。历史有效网格数至少 300，可在不足完整 30m 但达到 min_obs 后开始。L/W/normalization/采样分别记录；合法 as-of 重复网格值不视为独立样本。
- MAD=0 且 x=median 时 Z=0；不同则该维不可估，整个观测向量无效，记录原因。不能除 epsilon 制造大数，也不借用 Step 06 的 DISCRETE_CHANGE 信号。之后 baseline 仍可接纳该列有效原值；重新满足条件后恢复推断。
- 可在单项 `features[]` 设置 `normalization: identity`，将已具备所需尺度的有效值直接送入观测向量。该维跳过 MAD 预热和裁剪，仍受相同的采样、时效、缺口和可用时间约束。显式选择进入运行配置 hash。
- 对有效 Z clip 到 [-6,6]，保留原值、未裁剪 Z 与裁剪标志，不删除真实 stress 样本。任一列缺失/过时/无效则不输出伪概率或沿用旧 regime 作当前结论，清空 filtering/确认状态并中断 episode。源缺口/session 边界另清空 rolling baseline 并重新预热；普通文件/批次边界保持状态。
- scope 前预热只读同一授权 session/split 历史，不在 scope 外输出。训练与推断使用完全一致的因果预处理；归一化允许仅依赖过去值的在线更新，不等于盘中重训 HMM。
- 输入维数>12 时启用 train-only PCA，以最少成分达到 85% 方差且不超过 6；达不到目标须报告实际解释率，不能声称达标。均值/loadings/维数随模型冻结。低维输入不做 PCA；不得在 development/holdout 上拟合或按未来输出动态选维。

## 4. 训练、版本与标签稳定

每真实合约独立训练。默认以前 40 个交易日训练，至少 20 个有有效观测的交易日；交易日由冻结日历决定，不是自然日。不足时返回 INSUFFICIENT_HISTORY，不因当前只有少量数据而自动降门槛。小型合成测试可显式覆盖门槛，但不得称为真实市场验收。

Walk-forward 默认 previous 40 trading days → next 1 trading day；设 R=refit_every_trading_days、H=inference_trading_days，按冻结交易日历每 R 个交易日生成一个目标模型，训练仅用其首个目标推断日之前的授权历史。模型计划有效期是从该目标日开始的 H 个交易日（包含首日）；参数在有效期内冻结。R=H=5 表示每五个交易日重训一次并计划使用五个交易日。有效期重叠时选当前日最近的计划批次，不按 likelihood 挑模型；H<R 时未覆盖日按 on_model_unavailable 处理，不能隐式延长计划有效期。

调度锚点采用冻结 SplitManifest 中首个获授权推断交易日，解析后保存 schedule_anchor_trade_date；无法确定时预检报错。锚点与发布 scope 无关，不因短 scope 或分块而重新计数。ModelManifest 保存目标推断日起止、训练范围、计划批次与日历/hash。训练上界、全部训练数据 availability 和 model available_time 必须早于对应推断决定时间；假设回放仍遵守 assumed_model_ready_time 规则。历史回放不能用全样本模型生成历史在线标签。SplitManifest 优先：重训及旧模型推断都须获授权，holdout 不得未经授权滚入拟合或用于参数选择；计划内使用有效旧模型不等于失败回退。

每天首 session 起点固定当日模型，盘中不训练、不启用迟到模型。计划模型不可用、过期或缺失时：skip_day 输出全天 MODEL_UNAVAILABLE；use_previous 从当时已完成、已可用且获授权的历史模型中按目标首日倒序选择最近一版（同批次冲突报错），允许超过其计划有效期用于显式回退，不得选择未来训练模型。记录 model_selection=scheduled/planned_reuse/fallback、fallback_reason、实际模型 ref、model_age_trading_days（从原目标首日计，首日为 0）、超出计划有效期的交易日数，并标记 fallback 为 degraded；原模型有效期不改写。无合规旧模型时仍全天 MODEL_UNAVAILABLE。回退不会触发额外训练，不以未来表现选模型；翌日重新按日初规则选择，实际模型切换时重置 filter/确认，不伪造市场 transition。

初始化转移矩阵对角为 0.95，非对角为 (1-0.95)/(K-1)，初始状态概率均匀；两者在 EM 中允许更新，防止后端自动随机初始化覆盖此配置。用固定 seed 派生 10 个独立初始化，最多迭代 200、tol=1e-4；只从有限且收敛的候选中选训练 likelihood 最大者，平局按初始化序号。保存所有尝试/收敛状态/失败原因；全失败则模型不可用，不能返回占位模型。

首次训练使用 model-local state_0…state_(K-1)，经济标签初始可为空。重训用相同特征空间的 state centroid 做 Hungarian 最小成本匹配，保存映射、距离和前模型 ref。PCA 时先逆映射到标准化特征空间，不能比较不同 PCA 轴；特征集合/K 变化须开启新的 label lineage，禁止伪装身份连续。BALANCED/DIRECTIONAL/LIQUIDITY_STRESS 只是基于训练 profile 审阅的候选名字，不强行赋予三个 state，也不把涨跌方向当 regime。

## 5. 在线 filtering、切换确认与时长

只用 forward filtering：p_t(j) ∝ emission_j(X_t) × sum_i[p_(t-1)(i)P_ij]，使用数值稳定的 log-space/scaling。每段起始 prior 为冻结 start_probability。输出完整 filtered 向量、argmax raw_state、最高/次高概率、margin 及 confidence band；平局取最小 model-local index。置信度仅针对当前模型假设，不是绝对真概率。

confidence band：p<0.60 uncertain，0.60<=p<0.75 weak，0.75<=p<0.90 confident，p>=0.90 strong。保留 raw_state 和 confirmed_state 两个字段，不把持续性规则误写为 posterior。

初始 confirmed_state 为 unknown；同一候选 raw_state 必须 p>0.70 连续两次有效观测才确认。3s 网格下两次观测占两个采样槽，首末时间戳差为 3s；本规格不将其含糊地称为“已经过 6s”，检测时间以第二次证据可用为准。第一次确认初始化状态，不输出虚假的 REGIME_TRANSITION。

已有状态时，切换还须距离上次确认时间至少 9s（实际经过时间）；保持候选连续计数，在时长门槛与确认条件同时满足的当前点宣布。候选改变/概率不达阈值/无效时中断计数，禁止回填生效时间到首个候选点。unknown 不冒充旧 regime；重训/model 切换重置 filter 和确认，不把 index permutation 或跨 session 重新初始化记作市场 transition。

REGIME_TRANSITION 由本步输出，包括 previous/new state、candidate_start、confirmed_time、detected_time 和证据概率，不写入 Step 06 的 shock/shift 计数。duration_seconds 是从已确认开始到当前的已观察时长；最终 duration/peak 等只作事后 summary。gap/session/model/scope 边界按原因关闭或右删失，不声称自然结束。期望时长另存 E[D_k]=1/(1-P_kk) steps 与 steps×3s，P_kk=1 时标记无界而非除零。

离线 Viterbi/smoothed 不属于首版交付，未来扩展须单独 artifact namespace 并标 retrospective_only，禁止作为在线 feature。参考文档的 direction/liquidity/fragility scores 本版可留 null，直到显式冻结输入、权重和公式，不由未定义的经济标签臆造。

## 6. 产物、质量与复现

所有产物遵循 [Common Contracts](../../COMMON_CONTRACTS.md)，数值表 Parquet、模型与元数据通过 manifest/hash 引用：

- **RegimeConfig/ModelManifest**：有效配置、输入/split/日历/版本、预处理/PCA、HMM start/transition/means/covariances、训练范围和模型可用时间、全部初始化结果、label mapping、checkpoint 与状态。
- **RegimeStateTable**：instrument/trade_date/session、event_time/available_time/detected_time（未知则 null）、model_version、raw/confirmed regime_id/name、filtered probabilities、second_best/margin/confidence、start_time/observed_duration、quality/status、输入引用/有效计数和裁剪信息。
- **RegimeTransitionTable / EpisodeTable**：稳定 IDs、前后状态、确认时间/证据、成员引用、边界/删失原因及 as-of 时间。无需存在任何 Event artifact。
- **RegimeQualityReport**：训练/推断 coverage、OOS log likelihood（另报有效样本数及每观测值）、每状态 occupancy、duration 均值/中位/p90、expected duration、transition matrix/频率、centroid/映射稳定性、原单位 factor separation；明确 raw/confirmed occupancy 分母和 unknown/删失排除数。

occupancy>=5%、median completed duration>15s 是首版健康目标；不达标标记 degraded 并报告，不能篡改路径或伪称算法失败。报告对角与非对角、非 transition 点 p>0.70 占比、特征差异和跨窗口稳定性；无足够交易日/episode 则不可估，不强制命名或宣称统计显著。未来 response separation 放在后续独立验证，不进入本步训练、默认评价或状态定义。

训练只加载有界选中样本并记录内存限制；推断流式/checkpoint 保存 rolling 队列、posterior、候选计数与开放 episode。相同 config/input/model/seed 的分块、恢复和重跑产生等价结果及稳定 IDs；改配置生成新版本，不改上游或 Step 06 结果。未启用本步不影响 Step 05 完成；空输入、无可估向量、训练失败必须有可机读原因和合法空产物。

**前置**：Step 05 及其显式上游结果引用；**并行正交**：Step 06；**后续消费者**：Step 08。实施与验收见 [IMPLEMENT](IMPLEMENT.md)、[VERIFY](VERIFY.md)。

## 需求闭环：回放与上游质量（2026-11-10）

用户确认：未知 availability 的 `research_only` 输入允许按 event_time 假设回放。冻结 `unknown_availability_policy: event_time_replay`，manifest 与受影响行标记 `availability_unverified`、`event_time_assumed_replay`；源 available_time 不改写，派生 available_time/detected_time 在无法核实时保持 null。假设时钟只用于回放排序、as-of 和历史截止，不是实际可用时间证明，禁止在线有效性或可交易性声明。已知 available_time 的行仍必须满足 available_time<=网格 t；缺失者按 event_time<=t 选择。任何历史 baseline 或模型训练依赖含未知 availability，标记须传递到受影响的输出，不能因当前行已知而解除。

同时检查 value 与父 audit、相关字段的 source-gap lineage；as-of 路径 `(matched_time,t]` 上已知缺口及同时间 value/gap 冲突均不可越过。普通无更新不等于缺口。已有合法所选结果不受上游整体 PARTIAL 阻塞；缺产物与行级无效分别报告。中位数采用排序中间值，偶数取中间两数均值；MAD 同样处理。

这次闭环不批准实际运行的 feature 选择或时效参数；refs、scope、split、max_feature_age 仍须显式冻结，示例不可直接冒充真实绑定。软件实现与测试仍待交付。

### 用户确认的训练与不可用策略

- 正式真实数据验收保留至少 20 个有效训练交易日。短数据只验收 INSUFFICIENT_HISTORY 的正确处理，不下调门槛拟合市场模型。缩小门槛仅限标记 synthetic 的算法 fixtures。默认取推断日前 40 个日历定义的交易日范围内获授权数据，不因有效天数不足向更早历史静默扩展；至少含一个有效向量的日计为有效训练日，另报每天覆盖与样本量，不据此声称统计充分。
- training.on_model_unavailable 默认 skip_day，可配置 use_previous。按上文调度和日初选择规则执行；use_previous 允许最近合规旧模型回退并记录原因、年龄及 degraded；无可用模型时全天网格 status=MODEL_UNAVAILABLE、具体 reason，概率/raw/confirmed state=null，合法空 transition/episode 表。历史不足 reason=INSUFFICIENT_HISTORY；模型未生成则版本为 null。不盘中切换或回填。
- 对已知 availability，模型可用时间必须不晚于日初检查点；对上述假设回放，训练依赖 event_time 必须早于推断日，使用显式 `assumed_model_ready_time`（推断日首 session 起点）执行回放日初检查；model available_time 保持 null，记录真实离线 fit 时间但不把它当历史可用时间。所有状态继承假设标记。假设回放不证明模型当时能及时训练完成。
- HMM 的每个连续有效 session/gap/split 片段是独立训练序列，边界不计转移；每段第一点用 start_probability×emission 归一化，不能先多乘一次转移矩阵。普通无效向量也切断序列。split 切换清空 baseline/filter/确认状态；一般缺失仅接纳各列当前有效原值并按时间淘汰历史，源 gap/session 则清空全部 baseline。
- 有效观测但置信度不足时保留已确认状态，清空候选计数；无效观测则 confirmed=unknown 并中断 episode。回到已确认 raw_state 清空待切换候选，不产生自转移。
- 标签匹配使用共同标准化特征空间 centroid 的平方欧氏距离；总成本平局按旧 label 顺序对应的新 local index 向量取字典序最小。特征顺序可规范化后匹配；特征集合/K/标准化语义不兼容时开启新 lineage。
- regime 自然切换时旧段 end_time=confirmed_time；边界中断使用 censor_time/last_valid_time/observed_duration，最终 end_time/duration=null，时长健康目标排除删失段。

### 冻结 audit 的保守回放规则

- 复用现有 value/audit 产物，不新增 audit 字段、采集流程或历史时间重建任务。运行开始时冻结所消费 audit 的 refs/hashes，与 value 一起进入运行身份；运行及恢复期间不得换成最新 audit。
- audit 证据已有可靠 available_time 时，仅在该时间不晚于当前判定网格时参与判断。不得用缺口覆盖区间的起点、文件修改时间或离线生成时间冒充证据的历史可用时间。
- 所消费 audit 不能证明历史可用时间时，整次运行保守限定 research_only，复用 availability_unverified、event_time_assumed_replay 标记，所有输出及其 baseline/model 依赖继承标记，派生 available_time/detected_time 保持 null。按冻结快照中已有的缺口覆盖区间执行质量屏蔽；这是事后质量约束下的假设回放，不声称当时已知缺口。无缺口记录也不据此证明当时质量证据完备。
- 新增或修订 audit 必须冻结为新输入身份并产生新版本结果，保留旧产物，不倒写已发布信号。同一快照下保持可复现；更换 audit 快照后，不承诺历史结果不变。未来 value 的因果不变性测试须保持所消费 audit 快照不变。

### scope 截取与完整状态预热

- scope 只控制发布范围，不是状态 reset 边界。首个输出网格之前，必须从同一授权 session/split 的确定性 reset 边界按时间顺序完整回放，或从身份与输入前缀一致、位于该网格之前的 checkpoint 恢复后继续回放；不能只补齐 rolling baseline 窗口。记录实际回放起点、边界原因及 checkpoint 引用。无足够授权历史时从合法起点重新预热并显式报告覆盖限制，不宣称与拥有更多授权历史的运行等价。
- 预热必须执行全部逐点状态更新，包括 baseline、CUSUM/恢复计时或 HMM posterior/确认候选、已确认状态、开放 episode、峰值及未知 availability 依赖传播。Step 07 仍遵守推断日日初模型检查；scope 从盘中开始也不得绕过日初选择检查或盘中启用迟到模型。
- 共同输入、模型和授权历史下，长短 scope 的重叠网格状态及触发决定必须一致。逻辑 trigger/episode ID 不包含仅用于发布的 scope 起止；配置/产物身份仍记录 scope。scope 末尾仅对输出视图标记右删失，不清除可继续运行的内部状态。
- 在 scope 前已开始且与 scope 相交的 episode 输出承接行，保留原 ID/start_time，标记 left_truncated=true；其余段标记 false。scope 前 trigger/transition 不在本次明细表重发；成员引用须使用可解析的既有产物，或在本次 episode 行保存边界前证据摘要（原触发/确认时间、状态、方向及输入引用），不留下指向未发布行的悬空外键。报告分开列出 scope 内新开始段数与承接段数；事件发生率仅计 scope 内新开始段，时长健康目标排除左截断段。未在 scope 内结束的段继续按右删失规则输出。
