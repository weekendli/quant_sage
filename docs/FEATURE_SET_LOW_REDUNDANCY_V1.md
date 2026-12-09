# 国债期货低冗余 FeatureSet v1：16 项候选

状态：**结构去重完成；Study 已创建、FeatureSet @2 已冻结、计划 READY；经验相关性未测，未提交 Run。**

对象和验证证据见 [Study / FeatureSet 创建结果](acceptance/2026-11-08/TREASURY_STUDY_CREATION_RESULTS.md)。

本版取代 [完整 v2 提案](FEATURE_SET_2025_FIVE_DAYS_FULL_V2.md) 作为当前计算目标，
将原 610 项目标重组为 16 个候选研究维度；完整 432 业务 catalog 保留作扩展库，不再默认全量计算或进入搜索。
16 项含原库代表项、原依赖量升级的研究维度及重绑输入的统计量，因此不是旧 610 项的简单子集。
本版不修改算子公式，也不把“结构低冗余”写成已经验证的“低相关”。

## 1. 样本与实现约束

用户已确认扩展到 **8 个连续交易日**：2025-01-06、07、08、09、10、13、14、15。
01-06 至 01-08 为校准日；01-09、10、13、14、15 为完整五个观察日。
合约仍为 TS2503/TF2503/T2503/TL2503，逐合约计算。
只使用连续上午/下午会话；不跨午休或隔夜；保留 gap、stale、有效性及 research_only 契约。
基底源为 `cffex_treasury_l2_full79@2`；已从其冻结行情派生并注册 scoped 源
`cffex_treasury_l2_20250106_20250115@1`，绑定本次字段单位与 tick 元数据。

### 已补齐的 tick 元数据与范围检查

用户原文件为 [cffex_market_metadata_2025.json](../configs/reference/cffex_market_metadata_2025.json)，保持原样。
本次生成 [限定日期元数据](../configs/reference/cffex_market_metadata_20250106_20250115.scoped.json)，
只覆盖 `[2025-01-06,2025-01-16)`，不将用户填入的上市日期视为当前 tick 对全部历史都适用的证明。
四品种 tick 为 TS=0.002、TF/T=0.005、TL=0.01，来源为用户声明。

[只读预检](acceptance/2026-11-08/treasury-eight-day-preflight.json) 已确认冻结日历连续、32 个合约日分区存在，
共 696,084 条 accepted quotes（包含非连续交易阶段），五档正价格的 tick 网格不匹配数为 0。
这不是独立官方历史规则核验，也不代表日内无缺口或量的口径已验证。

原全量源 @2 未改动。限定范围的 DataSource 已创建、验证并绑定 metadata hash；
其 source index 仅包含目标 32 个合约日，覆盖 64 个连续 session scopes。
未把本次限定规则直接绑定全历史，也未扩展 valid_from 绕过全量 adapter 的覆盖校验。

使用修复后的 business catalog 3.0.0 / `business_windows_v3` 和 statistical catalog 3.0.0 /
`statistical_windows_v5`，Step 03 保持现有 2.0.0。
既有 A1–A5 修复结果见 [验证报告](acceptance/2026-11-08/FEATURE_OPERATOR_REMEDIATION_RESULTS.md)；
本次没有重新声称运行这些验证。

## 2. 16 项明确名单

优先级数字越小，后续发生相关冲突时越优先保留；这不是已经测得的贡献排名。

| 优先级 | item_id | 定义 | 独立研究含义 | tick 依赖 |
| ---: | --- | --- | --- | --- |
| 1 | spread_now | `spread_ticks` 快照 | 即时 touch 成本 | 是 |
| 2 | obi_touch_now | `obi_snapshot(d0)` | 即时 touch 方向 | 否 |
| 3 | depth_level_now | `depth_ref_5` | 盘口容量水平；不同时加入两侧总深度 | 否 |
| 4 | quote_interval_now | `quote_interarrival` | 快照更新间隔；不是订单到达强度 | 否 |
| 5 | price_move_fast | `mid_move_ticks__h3s` | 短时有符号价格位移 | 是 |
| 6 | flow_fast | `active_flow_imb__h3s` | 短时主动量方向代理 | 否 |
| 7 | volume_pressure | `volume_to_depth__h1m` | 成交活动相对容量的压力 | 否 |
| 8 | price_dispersion | `std(price_move_fast), W=5m` | 短时位移的局部离散程度，不冒称 RV | 是 |
| 9 | coverage_stress | `min_coverage__d2__q50__h3s` | 固定代表空间/size 的弱侧容量 | 是 |
| 10 | obi_broad | `obi__d5__h1m` | 较宽价格空间方向，是否提供增量需实测 | 是 |
| 11 | price_move_slow | `mid_move_ticks__h5m` | 慢尺度方向 | 是 |
| 12 | flow_slow | `active_flow_imb__h5m` | 慢尺度主动量方向 | 否 |
| 13 | size_cost | `size_spread__q50__h3s` | 相对规模成本；与 touch spread 的冗余需筛选 | 是 |
| 14 | obi_memory | `CO_f1ecac(obi_touch_now), W=5m` | 盘口方向的相关衰减尺度 | 否 |
| 15 | depth_instability | `iqr(depth_level_now), W=5m` | 容量稳定性；与容量水平的冗余需筛选 | 否 |
| 16 | activity_structure | `SP_Summaries_welch_rect_centroid(quote_interval_now), W=5m` | 更新节奏的频谱结构，受采样影响 | 否 |

合计：4 快照 + 8 业务 + 4 统计 = **16 候选**。其中 9 项无需 tick、7 项依赖 tick；
用户 tick 已通过本次范围校验并绑定 scoped DataSource；实际计划中的 tick 阻塞已消除。
这不是承诺 9 项全部有数值；非法输入、缺口、完整历史和后端条件仍可导致 NA/blocked。
不要求凑足 16 个最终保留项，最终可能更少。

## 3. 去重及不选规则

### 确定重复

- 当前 d0 仅使用 L1，距离权重均为 1，故同输入/掩码/窗口的 `wobi(d0)` 与 `obi(d0)` 相等；只保留 OBI。
- `depth_imbalance_1` 与 `obi_snapshot(d0)` 在相同数据有效域上等价；只保留后者。
- 反号镜像、同公式别名、同单位线性重标和相同已解析定义只占一个研究维度。
  canonical ID/hash 或有效掩码不同仍保留审计映射，不能篡改历史身份。

### 网格缩减与疑似冗余（不是恒等式）

- 全 8 个窗口不再铺开：方向变量仅取 3s/5m；成交压力取 1m；不追加 1s、10m、15m、30m、60m 近邻组合。
- OBI 仅保留 touch 快照和 d5/1m 两个代表；不再遍历 d1/d2/d3。d5 不等于固定五档。
- size 只取 q50；q25/q100 暂不纳入搜索。空间和 size 的变化可能改变信息，不能称其余项无效或完全重复。
- F03 非 d0、F05 capacity imbalance 暂不选，先用 OBI + 弱侧 coverage 表达方向/容量，后续需证据才能追加。
- F06 保留一项，但其与 spread/coverage 可能高度相关；由经验筛选决定是否留下。
- F07/F08 窗口语义仍 pending，本轮不选，也不使用其全部快照绕过该门槛。
- F12 是组合效率指标，净流接近零时对分母敏感；暂不作为基础搜索维度。
  它不能仅凭本版 F09/F10/F11 被精确重建，故这里只是研究优先级排除，不标成数学重复。
- mid、microprice、两侧深度、累计量、reset、tick 和目标 size 如为计算所需，仅保留为依赖或审计量。
  绝对价格水平不进入本版市场状态搜索。
- 取消上一版 96 描述 + 32 shape 的笛卡尔扩展；只保留名单中 4 个统计量，不添加同输入 mean/median/多分位/多 W。

逐个 432 业务定义的 selected/not_selected 原因在 [selection manifest](examples/treasury_low_redundancy_v1_selection.json) 中列出。
它不是相关性实测结果，也不删除原 catalog。

## 4. 计算目标与依赖必须分开

[FeatureSet draft](examples/treasury_low_redundancy_v1.feature_set.json) 按当前 `feature_set_v1` schema 描述：
16 个研究目标 + 10 个必要内部定义 = **26 个 definition items**。
配置已通过 owner 冻结为 `treasury_low_redundancy_v1@2`；Study revision 2 关联该版本。
@1 因旧 live owner 的统计单位占位符问题未被使用，保留历史；当前仅使用 @2。

- Run 显式 selected item IDs 必须来自 selection manifest 的 `target_item_ids`，上限 16。
- `dependency_item_ids` 中 10 项由依赖解析按需计算，不加入搜索矩阵。
- 使用 `missing_dependencies=compute_within_allowed_steps` 和允许步骤 `[3,4,5]`；
  **不得因 draft 共 26 items 而默认全选为 26 维研究目标**。
- 已注册/缓存的依赖可复用，但统计输入必须绑定本 draft 指定的源序列，不能换成旧版平滑输入。
- 本次只授权并完成 Study / FeatureSet 创建，没有提交 Run。后续不得静默换成 ready-only 子集或改变指标定义。

## 5. 待执行的经验低相关筛选

本节是确认后采用的预注册规则，**本次未运行**。只减少与 event/regime 识别有关的输入冗余，
不使用未来收益、事件效果或策略绩效决定保留项。

### 5.1 校准范围和对齐

- 01-06、01-07、01-08 为筛选校准日；01-09、10、13、14、15 为五个观察日，
  仅观察冻结集合的稳定性，不据其结果回改本版。
- 每个合约分别计算，禁止直接合并四合约的原始水平值算相关性。
- 原快照/业务结果保持原始时间戳；统计用 1s 采样、W=5m、max feature age=5s。
  std/iqr 每 5s 评估，两个 catch22 每 30s 评估；都要求完整 300 样本，catch22 min_samples=256。
- **仅筛选时**对齐到各连续 session 起点的 1m 共同评估网格，向过去 as-of、最大 age=5s，
  保留实际时间和 gap 标记。不改变业务快照权重，不跨 session，不把重叠分钟点视为独立样本。

### 5.2 单变量质量门槛

对每个合约的前三天：

1. 排除合同规定的初始 warm-up 后，有效覆盖提议至少 80%；gap 引起的后续失效不能从分母偷偷删掉。
2. 常量或质量问题进入 quarantine，不计作“相关度低”。IQR=0 只作集中度标记，不能将仍有尾部变化的序列误判为常量。
   离散/近常量变量同时报告 top-value share；top-value share≥99% 时标记 near-constant，
   不进入本版相关筛选，尤其检查 spread 和 coverage 饱和；这些稀有变动可另留 event 审计，不作本版公共搜索维度。
3. 所有候选仍保留在报告中，分别给出 eligible / constant / low_coverage / blocked / insufficient_evidence 原因。
4. 上述阈值是拟定规则，不是数据测量结果；若需改阈值，先新建选择规则版本，不能观察后调到想要的数量。

### 5.3 相关冲突与确定性保留

- 在成对有效的相同分钟点计算 Spearman，使用绝对相关度，同时报告 Pearson 作为诊断。
- 每对每合约须至少 300 个成对有效点并覆盖至少两个校准交易日；不足则为 **未知**，不能填 0 或宣称低相关。
- 另按日计算：每天至少 100 个有效对才出日相关；以 |ρ|≥0.85 为冲突阈值。
- 一个 pair 在任一合约的校准合并相关达到阈值，或在该合约至少两个有效日达到阈值，就建冲突边；
  不平均不同合约的正负相关来抵消冗余。Pearson≥0.90 单独标记供检查，不自动替代主规则。
- 按 §2 的固定优先级逐项加入：若与任何已保留项冲突则不加入，并记录触发 pair/合约/日期/样本数；
  否则保留。**不把整个连通分量只选一项**，避免 A-B、B-C 相关却错误删除互不相关的 A/C。
- 为四合约生成公共选择时，只允许通过四合约质量门槛、且与已保留项在四合约均有充分 pair 证据的候选；
  不满足者单列为待复核项，不偷偷宣称公共集合通过验证。
- 如公共集合损失某个语义轴，明确报告轴缺失，不为了凑轴强留高相关项；
  也可另给每合约集合，但不将其冒充同一个公共模型输入。

最终对保留项在校准区间内复核：所有有效、证据充分 pair 均满足 |Spearman ρ|<0.85；
未知 pair 不得存在于声称“已验证低相关”的公共集合中。
该标准仅保证选定时段/网格下的两两单调关系较弱，不保证非线性独立、长期稳定、无多变量共线性或可预测性。
另外报告五天观察期的 pair 漂移、单变量 coverage、条件数/多变量诊断（满足样本与尺度条件时）；
发现问题进入下一版，不据观察期结果自动改写本版。

## 6. 预算、结果和验收

正式执行前先展示 16 目标 + 依赖的 plan/分区/预算/blocked 情况，确认后才提交计算。
本次已物化三份 plan，all/calibration/observation 全部 READY、blocked=0；未提交 Run。
8 日对应 32 个合约日、64 个连续 session scopes；26 个定义按每 session 展开粗估 1,664 个 work units，
实际以物化 DAG 为准。拟定 planner 上限为 work_units=2,000、partitions=40、concurrent_jobs=1，
不沿用 610 项配置的耗时估计；这些上限不代表 OS 已强制限制 CPU/内存比例。
相关性筛选本身也是研究选择动作，规则版本、所有 16 候选和删除原因均需登记。
本轮不计算原 432 项来挑出这 16 项，也不生成 610 维矩阵后再降维。

交付应包括候选/依赖清单、16 维以内的实际结果、训练期相关矩阵/样本数/coverage、冲突边、
确定性选择轨迹、最终保留列表及旧→新映射、观察期稳定性报告。
event/regime 检测器及候选组合搜索不在本次配置变更中实现。

配置验收：16 个唯一研究目标、10 个唯一内部依赖、8 个业务项均来自原 432 catalog，
所有引用、版本、metric 和字段合法；辅助依赖不混入搜索列；无名义低相关实测结论。
数值验收与算子审计采用已修正版本，并遵守已有时间/源/缺口契约。

## 7. 本次实际工作

仅归档旧目标、编制新 Markdown、生成 draft/selection manifest 并作静态校验。
未计算候选值、拟合相关性、筛选真实变量、冻结定义或提交 Run。
当前可以确认的是“从完整网格改为 16 个结构去重候选”，不是“已得到 16 个低相关变量”。

接续已完成 3+5 日期范围、用户元数据校验和价格网格检查；用户原 metadata 未改动。
用户随后要求创建 Study / FeatureSet：已注册 scoped 数据源、冻结 @2 并创建 Study revision 2，
完成三份只读 plan 和独立读回。未计算研究特征、测量相关性或提交 Run。
