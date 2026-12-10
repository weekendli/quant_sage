# Feature 算子复核：正常公式通过，边界与契约仍有问题

本报告针对 [五交易日 FeatureSet 提案 v2](../../FEATURE_SET_2025_FIVE_DAYS.md) 涉及的算子，
以原始 [432 项公式](../../references/gov_bond_l2_feature_spec.md)、Step 04/05 执行契约和现有代码为依据。
结论：**不能认定全部正确；本轮确认 5 项问题，修复及针对性验证应先于正式研究计算。**
未修改生产算法，未冻结 FeatureSet 或提交五天样本 Run。未改变既有阶段验收的历史记录。

后续执行入口：[算子修复方案与 Agent 交接](FEATURE_OPERATOR_REMEDIATION_PLAN.md)，包含 A1–A5 的修正语义、版本策略、分阶段任务和验收标准；尚未实施。

## 1. 已确认问题（按优先级）

### A1 · 高：业务端点 as-of 未覆盖实际依赖上的已知缺口

位置：[business_windows.py](../../../quantsage_discovery/research/business_windows.py)，
`_mid_move_window` / `_flow_windows` / `_endpoint`。

F11 的最小反例：当前时刻 t=20s，L=10s，名义窗口起点为 10s，
历史 mid 通过 as-of 命中 8s，9s 存在影响 mid 的已知源缺口，端点 age=2s、未超 5s 限制。
实现只检查 `[10s,20s]` 的 gap，未检查实际端点到名义起点之间的依赖。
mid 从 100 到 101、tick=0.005 时，实际输出 **200 ticks、invalid_reason=null、缺口 ID 空集**。

这样在实际引用跨过已知缺口时仍给出正常值，违背“不能跨缺口误连”的质量契约。
直接复现为 F11；F09/F12 的累计量端点采用相同名义起点检查模式，静态审阅发现同类风险，
但本轮未将其宣称为分别完成了独立反例验证。

建议：对每个端点角色检查实际命中记录到使用时刻的依赖区间，保持字段级 scope；
按 gap 类型及既有恢复规则阻断跨 gap 的端点引用，保留证据，不能只扩大一个全局区间误伤不相关字段。
补齐 exact-time、age 临界、缺口在端点之前/之后、午休和重新积累历史后的恢复测试。

### A2 · 高：统计采样 as-of 同样可以跨过未检查的缺口

位置：[statistical_windows.py](../../../quantsage_discovery/research/statistical_windows.py)，
`compute_statistical_window` 的 sample lookup / `_sample_gaps` 调用。

W=5s、t=10s 的样本点为 6、7、8、9、10s；6s 向过去命中 3s 的值 3，
4.5s 存在已知缺口。实现检查 6s 对应采样格 `(5s,6s]`，未覆盖 `(3s,6s]` 的实际取值路径。
后续样本为 7、8、9、10，实际输出均值 **7.4、invalid_reason=null**。

缺口在统计名义窗口外，却处在前向持有的输入依赖内；仅检查当前格或 max age 不足以保证连续性。
该采样共享于描述统计及 catch22/tsfeatures；本轮最小反例直接复现的是 mean。

建议：将取值路径上的字段相关 gap 纳入样本可用性检查，并继承父业务窗口的 gap lineage；
先形成有效样本网格再运行各统计后端。不能用插值、补零或放宽 min_samples 绕过。

### A3 · 中：F10 输出单位与公式矛盾

位置：`business_windows.business_template_documents` 及
`statistical_windows.INPUT_VIEW_WHITELIST['business:volume_to_depth']`。

公式为 `sum(volume_increment)/mean(depth_ref)`；当前两者输入类型都声明为 `source_size_unit`，
比值应为 **dimensionless**。实现与统计白名单却都声明为 `source_size_unit`。
数值公式正常样本通过，但单位契约错误会传播到统计输入及跨指标解释。
试将 F10 改成 dimensionless 输入，当前白名单会拒绝，因此不能仅改文档显示。

建议：模板、统计白名单、冻结定义及单位审计一起版本化修正。
如果未来源元数据表明成交量与挂单量有单双边或其他计数口径差异，应额外声明缩放；
“无量纲”不等于已经证明源口径可直接比较。

### A4 · 中：F12 及 epsilon 的单位元数据不一致

位置：`business_windows.business_template_documents` 及
`statistical_windows.INPUT_VIEW_WHITELIST['business:flow_impact_eff']`。

F12 为 `signed_mid_move_ticks/(abs(net_flow)/mean_depth+epsilon)`。
分子按项目单位体系为 ticks，归一化 flow 为 dimensionless；输出应保留 **ticks / normalized-flow** 的含义，
不能与 OBI 等纯无量纲比值混标。当前模板/统计白名单将其标为 dimensionless。
epsilon 加在 dimensionless 项上，却在参数 schema 标为 `normalized_flow_per_tick`，也应统一。

建议：在项目单位词汇中明确 F12 的单位，统一模板、白名单和 epsilon；
保持原数值公式，使用新版本定义/hash，不改写既有冻结结果。

### A5 · 中：F12 对公式未使用的原生区间成交量设置额外失效条件

位置：`business_windows._TEMPLATES['flow_impact_eff']` 与 `_flow_windows` 的 F12 分支。

原 F12 公式依赖累计 BUYVOL/SELLVOL、平均深度、mid、tick 和 epsilon，不使用 TRADEVOLUME。
实现却把 `volume` 作为必需角色，并因任何区间量无效返回 `NO_VALID_OBSERVATIONS`。

最小对照：累计量、depth、mid 和 tick 全部相同，原生区间量有效时 F12 为
**133.33333333324444**；只将最后一条区间量设为 NA，F12 变成 NA。
公式中的所有有效输入均未变化。现有 Step 04 依赖列表也含 volume，说明这是规格分解与公式之间的冲突，
不能仅解释成实现某一行笔误。

建议：按原公式移除额外 volume 依赖及其 gap/validity gate，或单独明确其为额外质量筛选规则并命名、版本化。
不要在统计/规律发现中让这一隐藏筛选改变 F12 的样本集合。

## 2. 正常数值检查已通过的范围

[独立审计脚本](audit_feature_operators.py) 用 Decimal 原始盘口、非均匀时间点、变化的 size、
非均匀 tick distance、部分无法完全覆盖的 q100 构造小样本；预期值直接按公式计算，
不调用生产的深度/VWAP/窗口辅助函数计算 expected。

| 检查 | 实际结果 |
| --- | --- |
| F01–F08 全 50 个快照定义，每项 14 个观察 | 700 次比较通过 |
| F01–F06、F09–F12 全 384 个已实现业务组合，每项 14 个观察 | 5,376 次比较通过，包含合法 NA |
| F07/F08 的 48 个业务窗口 | 未计算；聚合语义未定，不能判为正确 |
| 原有相关测试 | 96 passed，17.12s；无 skipped |
| 新增边界反例 | A1/A2/A5 已复现；A3/A4 单位错误由公式与模板核对确认 |

已核对的核心顺序：逐快照 ratio 后均值、逐快照目标 size、五档容量不足掩码、
累计量端点差、区间量只求和不再差分、窗口成交量除以平均深度、F12 的净量/位移组合。
原有测试另覆盖 future-prefix、session、reset、缺口恢复、样本 std(ddof=1)、统计白名单及锁定后端 golden。

这不代表真实五天数据的全量验证，也不代表新增 128 项统计配置已逐一冻结或完成端到端计算。
独立正常样本检查是在合法单 session 中调用算子，未证明任意异常输入、任意缓存/调度绑定均正确。
4 个受审算子文件在证据 JSON 中保留 SHA-256，以免后续代码变化与本结论混淆。

## 3. 复现命令与记录

```bash
PYTHONDONTWRITEBYTECODE=1 python -B -m pytest -q -p no:cacheprovider \
  --basetemp=/tmp/qs-feature-operator-audit-20261108 \
  tests/test_l2_primitives.py tests/test_business_windows.py \
  tests/test_statistical_windows.py tests/test_statistical_backends.py \
  tests/test_acceptance_remediation.py

PYTHONPATH=. PYTHONDONTWRITEBYTECODE=1 python -B \
  docs/acceptance/2026-11-08/audit_feature_operators.py \
  --output docs/acceptance/2026-11-08/feature-operator-audit.json
```

证据：[feature-operator-audit.json](feature-operator-audit.json)。
脚本对缺陷现状的断言用于记录反例，**不是 CI 中应长期保留的错误预期测试**；
修复时应转成断言正确行为的回归测试，并更新证据及算子版本/hash。

## 4. 对 FeatureSet 提案的影响

432 项的数量与参数网格没有因此变化，但“80 项可进入规划”仅是元数据/实现存在性分类，
不是通过本轮科学算子审计的承诺；F09/F10 等也应纳入修正或回归检查。
五天样本保持未执行状态。本轮不擅自实现 F07/F08、不改已有元数据、不覆盖冻结定义。
正式执行前应先完成 A1–A5 修复或显式契约决策及回归验收，再复核元数据、预算与用户确认。
