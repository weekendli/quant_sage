# Feature 算子修复方案与 Agent 执行交接

状态：**可交接的实施方案，尚未实施。** 本文承接用户对算子正确性复核的要求；
本次只交付方案，不表示已授权启动 2025 五交易日研究 Run。

## 1. 目标、证据与范围

修复 [算子审计报告](FEATURE_OPERATOR_AUDIT.md) 中 A1–A5，保持原始 432 项业务指标的公式、名称和参数网格。
正常公式不重写；修正实际依赖的缺口传播、单位元数据和 F12 多余依赖。

证据与入口：

- [原始公式（只读）](../../references/gov_bond_l2_feature_spec.md)。
- [五交易日 FeatureSet 提案](../../FEATURE_SET_2025_FIVE_DAYS.md)。
- [独立审计脚本](audit_feature_operators.py)与[旧实现反例证据](feature-operator-audit.json)。
- Step 04：[SPEC](../../steps/04_business_features/SPEC.md)、[IMPLEMENT](../../steps/04_business_features/IMPLEMENT.md)、[VERIFY](../../steps/04_business_features/VERIFY.md)。
- Step 05：[SPEC](../../steps/05_statistical_features/SPEC.md)、[IMPLEMENT](../../steps/05_statistical_features/IMPLEMENT.md)、[VERIFY](../../steps/05_statistical_features/VERIFY.md)。
- 全局：[AGENTS](../../AGENTS.md)、[共同契约](../../COMMON_CONTRACTS.md)、[架构](../../ARCHITECTURE.md)。

修复优先级与所属阶段：

| ID | 优先级 | 修改目标 | 阶段 |
| --- | --- | --- | --- |
| A1 | 高 | 业务端点 as-of 的实际引用路径必须传播字段相关缺口 | Step 04 |
| A3 | 中 | F10 输出单位改为 dimensionless | Step 04 定义；Step 05 接纳规则随后同步 |
| A4 | 中 | F12 输出单位和 epsilon 单位一致 | Step 04 定义；Step 05 接纳规则随后同步 |
| A5 | 中 | F12 移除公式未使用的 volume 依赖及失效条件 | Step 04 |
| A2 | 高 | 统计采样实际 as-of 路径必须传播缺口 | Step 05 |

本轮不实现 F07/F08 的窗口聚合、不补 tick 元数据、不安装/升级依赖、不实现 events/regimes，
不修改原始行情、冻结源、已有 Feature/FeatureSet/Run 或历史结果。
不因本轮修复把 Step 04/05 整体从 PARTIAL 改成 COMPLETE。

## 2. 开工规则和分工

先读 `/home/jianl/ops/AGENTS.md` 及适用的仓库 AGENTS；变更前说明目的、命令、影响和回退方式，变更后追加操作日志。
先执行 `git status --short`，识别已有未提交工作；仓库存在其他工作，禁止 reset、清理或覆盖不属于本任务的修改。
若审计 JSON 中的 source hash 与当前实现不同，先复现并确认该项仍存在，再修改；不要照旧行号机械打补丁。

遵循“一次一个阶段”的仓库规则，建议交接为三个顺序任务：

1. **Agent 04**：完成任务 T04、Step 04 验收和交付记录，停在 Step 05 之前。
2. **Agent 05**：读取 Agent 04 的结果及精确版本，完成任务 T05、Step 05 验收。
3. **验证 Agent**：完成任务 V，不以实现 agent 的报告代替独立验证。

这些是角色划分，不要求同时启动 agent。修改共享文件的任务必须串行，特别是
`catalog.py`、`execution.py`、示例、全局状态文档；由当前任务的实施者负责必要配套修改，避免并行覆盖。
每次交接给出实际文件、版本、测试命令、结果和未完成事项，不编造 commit SHA。

## 3. 本方案确定的修正语义

### 3.1 A1：业务窗口保留名义范围，并追加各端点的引用路径检查

设当前时刻 t、lookback L、名义起点 s=t-L；端点角色 r 的实际命中时间为 m_r≤s。

实施要求：

1. 保持已有 `(s,t]` / 端点相关边界检查，不把业务窗口本身改成 `(m_r,t]`，不改变求和/均值样本集合。
2. 对每个实际端点角色追加 `(m_r,s]` 的字段相关连续性检查，避免 age 合格但引用跨 gap。
3. 角色分别检查：F11 的 mid；F09 的 buy/sell；F12 的 buy/sell/mid。
   depth 仍按其窗口范围处理；tick 为合约/日期元数据，不因不相关盘口字段缺口失效。
4. bridge、原窗口和继承证据去重合并；出现相关 gap 时输出 NA、`KNOWN_SOURCE_GAP`，保留 gap/event/evidence IDs。
5. 保持 backward as-of、等时可命中、同 session、显式 max age 和授权边界。
   不允许为绕过缺口向未来取值，也不要越过缺口继续向更早寻找“可用”端点。
6. reset 检查与实际累计量端点保持一致，不跨实际端点之后的 reset；
   若 reset 已在命中端点之前且该端点已建立新累计基准，不永久阻断后续窗口。
7. 不将“所有角色最早端点到 t”合成一段无字段区别的全局 gap 检查；避免把别的角色才需要的历史误用于当前角色。

gap 的 point/closed_open 边界、字段映射、domain-wide 字段和 warning-only 分类沿用现有匹配器。
若有效命中记录与同时间同字段的 gap 证据冲突，须保守处理并写测试，不能用自选时间区间掩盖冲突。
不得为了 bridge 检查扩大原始读取权限；planner 已有 lookback/max-age 历史扩展需复核，超授权按契约阻断。

最小失败转成功回归：t=20、L=10、mid(8)=100、mid(20)=101、tick=.005、gap(9) 影响 mid、max age=5。
修复后应为 **NA + KNOWN_SOURCE_GAP + 对应 gap ID**，不再是 200 ticks。
删除该 gap 后应恢复 200 ticks；把 gap 改为无关字段不能误伤。

### 3.2 A2：统计采样检查“实际命中 → 采样点”的路径

设采样点 u、采样间隔 Δ、实际命中的输入时间 m≤u。

- 保留原采样格 `(u-Δ,u]` 的必要源质量检查，并追加 `(m,u]` 的字段相关 bridge 检查。
  取两者的相关 gap 证据并集，不能只检查当前一格。
- 不修改 grid origin、window W、evaluation stride、max feature age、完整窗口和 min_samples 语义。
- 父 business 值为 NA 且其原因是 KNOWN_SOURCE_GAP 时，继续继承父 audit 的 gap lineage。
  新 bridge 检查与父 audit 继承不能互相覆盖。
- 一格不可用即使整个完整 W 不可用；mean/std/quantile/catch22/tsfeatures 共用这个前置判定。
- 后端只消费已通过质量判定的完整样本网格。禁止通过插值、补零或减少 min_samples 绕过问题。

最小回归：t=10、W=5、1s grid，采样点为 6–10s；6s 命中 3s 的值 3，gap=4.5s，
7–10s 的值为 7、8、9、10，max age=5。修复后应为 **NA + KNOWN_SOURCE_GAP**，不再是 mean=7.4。
删除 gap 后应恢复 mean=7.4。追加未来数据不得改变已有结果。

### 3.3 A3/A4：单位决策

| 对象 | 旧标注 | 新版要求 |
| --- | --- | --- |
| F10 `volume_to_depth` | source_size_unit | **dimensionless**，相同 source-size 维度相除 |
| F12 `flow_impact_eff` | dimensionless | **ticks**；描述补充“每单位 normalized-flow 的 tick 位移” |
| F12 参数 epsilon | normalized_flow_per_tick | **dimensionless**，与 `abs(net_flow)/mean_depth` 相加 |

选择 `ticks` 而不是另造单位字符串，是因为 normalized-flow 已为无量纲，可复用项目已有 tick 单位。
数值公式和 epsilon 默认数值 `1e-12` 不变；F12 净流为零、深度为零等 NA 规则保留。
成交量与挂单量的单双边/计数口径仍需源元数据验证，不因单位改名而宣称已经验证。

Step 05 白名单须同步接纳新版 F10 dimensionless、新版 F12 ticks；反过来拒绝新版本的错误单位。
审计输出的 input_unit/output_unit 必须对应冻结定义。
若描述统计使用 `source_unit` 多态占位符，报告中必须能解析到所绑定输入的具体单位；
若实际不能解析，作为本任务必要的单位传播配套修正并加入测试，勿只修页面标签。

### 3.4 A5：F12 只依赖公式实际使用的输入

新版 F12 必需角色为：

```text
buy, sell, buy_reset, sell_reset, depth, mid, tick
```

移除 volume 的以下用途：模板 input_roles/input_units 要求、Feature recipe binding、依赖闭包、
执行读取、gap 字段依赖、有效区间量检查和以该字段为分母的 audit 计数。
不要全局删除 F10 或其他 feature 使用的 volume；复用 DAG 中它仍可能因其他选中项而存在。

F12 保留：累计量端点/reset、平均有效深度、mid/tick、相应缺口与零分母规则。
审计 n_total/n_valid 应有明确分母（例如窗口深度有效观察数），不能将成交量样本数改名后继续沿用，
也不能在 n_total 为窗口行数时仅把 n_valid 设置成最终值是否非空的 0/1。
若需改 audit schema，必须新版本、明确新字段；若能沿用已有字段，明确更新后的计数定义。

修复 Step 04 SPEC 中与公式冲突的 volume 依赖说明，保留“原始公式不变”的事实。
不要将隐式的额外成交量筛选包装为 F12 原定义。

## 4. 版本、旧结果和缓存策略

建议版本如下；若其他工作已占用这些版本，先检查并选择下一个未发布版本，记录映射。

| 对象 | 审计时版本 | 本轮目标 |
| --- | --- | --- |
| Business catalog/provider/template | 2.0.0 | 3.0.0 |
| Business implementation | business_windows_v2 | business_windows_v3 |
| Business formula ref | gov_bond_l2_business_windows@2 | gov_bond_l2_business_windows@3 |
| Statistical catalog/provider/template/metric docs | 2.0.0 | 3.0.0，按实际资源引用同步 |
| Statistical implementation | statistical_windows_v4 | statistical_windows_v5 |
| Statistical formula ref | quantsage_statistical_descriptions@2 | quantsage_statistical_descriptions@3 |
| Statistical input policy | step05_input_whitelist@2 | step05_input_whitelist@3 |

不变项：50 快照/432 业务名称及网格、Step 03 公式/版本、catch22/R 后端锁定版本及 golden 数据、冻结行情。
只追加 bridge 检查时不应为了方便把全源 `gap_policy_v1` 升级并重做 onboarding；
新消费端实现和定义身份必须明确包含该语义变化。若确需改共享 gap matcher 本身，先证明旧契约受影响范围并单独版本化。

必须同时检查：

1. 注册新版资源，不覆盖已有 `(id,version)`；新 Feature definition_hash 与旧版不同。
2. 新统计项引用新版 business Feature；input hashes、provider implementation、公式版本进入计算身份。
3. 新结果不绑定旧缓存。验证 cache hit/miss、Run planner 和恢复路径，不能只比较某个 JSON 字符串。
4. 当前 executor 按 `provider_key` 分派到函数，**只改常量不足以保证旧定义不会执行新函数**。
   本方案采用：历史结果可查询/比较；旧实现若无独立保留的 dispatch，则对旧定义的重新计算/缺缓存 resume
   **显式拒绝并给出版本不受支持的原因**，不得静默执行新算法。
   为旧定义保留独立旧实现也可作为兼容增强，但不作为本轮必需新增工作。
5. 旧的已完成缓存只服务其精确旧身份；禁止把旧缓存标成新结果。
   planner/执行器对旧版本的失败必须可诊断，不能破坏历史查询或把 completed Run 改成 failed。
6. helper/examples 常量和 template ref 要一致。清查 `examples/business_windows_workflow.py`、
   `examples/statistical_windows_workflow.py`、`examples/statistical_backends_workflow.py`、
   `examples/research_end_to_end.py` 及其他 F12 recipes；不要把 Step 03 版本一起硬编码升到 3。

## 5. 任务 T04：Step 04 修复

主要文件：`quantsage_discovery/research/business_windows.py`、必要的 `gap_policy.py` helper、
执行器/规划器中版本校验与字段依赖构造、Step 04 examples/tests/spec/results。

执行顺序：

1. 用当前实现复现 A1/A3/A4/A5，将独立反例改写为断言**正确行为**的测试，确认当前实现确实失败。
2. 实施按角色 bridge gap 检查；复用现有匹配器，保留 gap lineage 和本来正确的聚合顺序。
3. 按 §3.3/§3.4 修正 F10/F12 定义、F12 roles/recipe/读取与审计。
4. 发布新版 business 资源与 dispatch gate；验证新旧身份、缓存与旧结果查询。
5. 只运行 Step 04 及必要基础设施测试；交付本阶段结果，停下交接 Step 05。

T04 最低验收：

- A1 正反对照；F09/F12 各自新增有 gap/no gap 的端点反例，不把 F11 的测试当作它们已验证。
- m=s、age=上限、age>上限、m 前 gap、bridge 内 gap、t 后 gap、不同字段/合约/日期/session gap；
  point 与 closed_open 边界、warning-only、不足历史、同时间证据冲突均明确。
- reset 在实际累计端点之后被捕获；reset 在有效新基准之前不导致永久 NA；无未来 join。
- F10 单位 dimensionless；F12 单位 ticks；epsilon dimensionless；正常数值保持原独立公式结果。
- A5 的 interval-volume valid/NA/不存在 三个输入方案：只要实际公式输入相同，F12 数值及质量结果一致。
  对真实公式输入增加缺口仍必须失效；F10 自己的 volume 依赖保持有效。
- 新 F12 单独规划时无 volume 依赖；与 F10 同选时 volume 仅因 F10 存在。
- F12 audit 计数分母可解释、valid_ratio 真实、gap lineage 完整。
- future-prefix、宽/窄输出区间不变性、session/授权边界和失败恢复不退化。

## 6. 任务 T05：Step 05 修复（依赖 T04）

主要文件：`quantsage_discovery/research/statistical_windows.py`、必要的 `catalog.py` 单位解析、
executor 版本校验、Step 05 examples/tests/spec/results。先读取 T04 的实际新版本和输出 schema。

执行顺序：

1. 把 A2 转成正确预期回归测试，确认旧逻辑失败，再修 actual-match bridge 检查。
2. 合并自身采样 gap 与父业务 audit lineage；保持 true-session grid、完整 W 和 max age。
3. 同步新版 F10/F12 白名单、具体单位传播；保留 raw-mid shape 禁令、合法指标及后端版本限制。
4. 发布新版统计定义，确保选择的是新版输入；完成旧实现重新执行的版本 gate 和新旧缓存测试。
5. 完成 Step 05 与 T04→T05 序列化 artifact 集成验证。

T05 最低验收：

- A2 修复为 NA + KNOWN_SOURCE_GAP；无 gap 对照仍为 7.4；age 在/超过边界分别按规则处理。
- 覆盖被采样原始输入和父 business 输入；只有父 audit 保存的 gap 也可正确继承，不丢 ID/hash。
- mean/std/quantile 共用正确网格；catch22 与 tsfeatures 用 spy 验证无效窗口不会调用后端，
  合法窗口保留 selected-only dispatch；真实锁定后端 golden 继续通过。
- 完整 300/900 网格和至少 256 样本规则不变；常量序列、首窗口 warm-up、恢复后完整 W、future-prefix 和输出起点不变性。
- 新版 F10 dimensionless / F12 ticks 的合法冻结成功；新版本错误单位必须拒绝；统计 audit 中能追溯具体输入/输出单位。
- 不因新版白名单破坏历史已完成结果的读取；若旧定义不能重新计算，失败原因准确而不是随机 unit mismatch。

## 7. 任务 V：独立验收与交付

实施者不能直接将旧审计脚本的“复现缺陷断言通过”当修复成功。
保留旧报告/JSON；新建修复后的 verification 脚本和结果文件，A1/A2 断言 NA，A5 断言一致的正确数值。
可保留旧脚本作为历史复现材料并注明版本限制；它在修复后不再通过属于预期，不能偷偷改旧证据。

验收必须覆盖：

1. 独立正常公式 oracle：全 50 快照定义与全 384 已实现业务定义；不调用被测 helper 计算 expected。
2. 完整目录仍为 432，F07/F08 的 48 项仍 pending；FeatureSet 目标仍为 50+432+128，
   不将 blocked 定义伪装成 numerical success。
3. 独立验证 A1–A5；区分已执行的反例、静态推断和未覆盖情况。
4. 临时独立 workspace 中注册新资源→冻结最小 FeatureSet→plan→执行合成 artifact→query/audit/coverage；
   追加一个统计下游验证单位、NA 与 gap 血缘传递。源仅用合成 fixtures，不启动五天真实行情 Run。
5. 旧定义/旧结果与新版并存，缓存隔离、重跑幂等、resume、version reject 的证据可检查。
6. 复核本轮修改会影响的真实单分区回归测试，复用既有小范围验收 fixture；
   若缺少 tick 元数据，不能补假 metadata 宣称完成真实 F11/F12 数值验证。

建议命令（仓库根目录；临时目录使用未占用路径）：

```bash
PYTHONDONTWRITEBYTECODE=1 python -B -m pytest -q -p no:cacheprovider \
  --basetemp=/tmp/qs-feature-operator-remediation-step04 \
  tests/test_l2_primitives.py tests/test_business_windows.py \
  tests/test_acceptance_remediation.py

PYTHONDONTWRITEBYTECODE=1 python -B -m pytest -q -p no:cacheprovider \
  --basetemp=/tmp/qs-feature-operator-remediation-step05 \
  tests/test_statistical_windows.py tests/test_statistical_backends.py

# 再运行本次实际新增的版本/缓存/端到端回归文件。
# 各阶段相关检查通过后，最终集成再跑一次全量；无需反复全量重跑。
PYTHONDONTWRITEBYTECODE=1 python -B -m pytest -q -p no:cacheprovider \
  --basetemp=/tmp/qs-feature-operator-remediation-full

ruff check quantsage_discovery/research tests examples
git diff --check
```

命令路径为建议；先确认现有环境/配置。全量测试若因无关既有改动失败，记录失败基线与影响，不覆盖他人改动，
不在仍有相关失败时标为通过。任何 skipped/backend unavailable 都须单列。

最终应交付：

- 每项 A1–A5 的 fixed/open 状态、精确代码位置、新版资源和定义/hash。
- 实际测试命令、通过/失败/跳过计数、正常 oracle 比较数和反例期望值。
- 新旧缓存和 dispatch 证据、结果/audit/lineage 可检查路径。
- 新的 `FEATURE_OPERATOR_REMEDIATION_RESULTS.md` 和对应 verification JSON；不要覆盖旧审计报告。
- 更新 Step 04/05 RESULTS、全局 IMPLEMENTATION_STATUS/必要 tracker 和 FeatureSet 提案中的执行门槛。
  review inventory 的 operator_audit 状态只在修复验证完成后更新，并链接新证据。
- 说明仍未解决的 tick 元数据、F07/F08 和五天 Run 尚未执行。

## 8. 可直接复制给接手 Agent 的任务

```text
仓库：/data/src/quant_sage
请先读 /home/jianl/ops/AGENTS.md、仓库 AGENTS 以及
docs/acceptance/2026-11-08/FEATURE_OPERATOR_REMEDIATION_PLAN.md。
这是算子修复任务；请按本方案 T04 → T05 → V 的顺序执行，并遵守一次一个阶段。
每完成一个阶段写入实际测试/版本/剩余事项，再交给下一阶段，不提前宣称完成。

先读取审计证据并复现，不要依赖固定行号；保留已有工作区改动。
本方案已确定：F10=dimensionless，F12=ticks，epsilon=dimensionless；新版 F12 移除 volume 角色。
业务端点和统计采样必须按实际 as-of 引用路径传播字段相关 gap，并保留原窗口集合、age、session、reset 与血缘语义。
定义、实现、白名单和缓存身份要版本化；旧实现若不保留则显式拒绝重新执行，历史结果仍可读。

把反例转成断言正确行为的回归测试；不要修改旧审计 JSON 来伪造修复证据。
完成合成 artifact 集成、独立正常公式比较、版本/缓存/恢复验证，报告实际结果。
若需要额外修改共享接口，先证明是本任务必需；不要实现 F07/F08、补 tick、升级系统包或扩展 events/regimes。
不得提交 2025-01-06 至 01-10 的真实研究 Run；原用户要求 feature set 确认后再执行，修复验收不替代该确认。
```

本文件只完成任务拆解与交接；所列测试和修复均须由接手 agent 实际执行后才能标为完成。
