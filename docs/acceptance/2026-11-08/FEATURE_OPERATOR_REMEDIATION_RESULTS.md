# Feature 算子 A1–A5 修复与独立复验结果

日期：2026-11-08。执行顺序：T04 → T05 → V。基线包含工作区既有未提交修改；
未 reset、清理或覆盖其他人的工作。原始审计文件与旧 remediation 证据未修改。

**结论：A1–A5 全部 fixed，并通过独立正常公式 oracle、边界、合成 artifact
集成、版本/缓存/恢复和全量回归。该结论不将 Step 04/05 整体升级为 COMPLETE，
也不替代用户对 FeatureSet 的确认。**

## 1. A1–A5 状态与代码位置

| ID | 状态 | 修复位置与实际语义 | 独立证据 |
| --- | --- | --- | --- |
| A1 | **fixed** | [`_flow_windows` / `_endpoint_gaps`](../../../quantsage_discovery/research/business_windows.py#L392) 将名义窗口 gap 与每个实际端点到名义起点的 bridge 合并；F09 分别检查 buy/sell，F11 检查 mid，F12 检查 buy/sell/mid；reset 从各实际累计端点开始检查 | F11 over-real endpoint bridge gap 为 NA，control 200 ticks；F09/F12 各自 gap 失效；字段、session、identity、point/closed-open 与 lineage 测试 |
| A2 | **fixed** | [`compute_statistical_window`](../../../quantsage_discovery/research/statistical_windows.py#L499) 对每个采样点检查原 `(u-Δ,u]` cell 与 matched-record `(m,u]` bridge，并合并所有 gap 和父 audit lineage | 最小反例从 mean=7.4 改为 NA + `KNOWN_SOURCE_GAP`，删 gap 后恢复 7.4；父/采样 gap union 保留双方 ID |
| A3 | **fixed** | [`business_template_documents`](../../../quantsage_discovery/research/business_windows.py#L133) 与 [Step 05 whitelist](../../../quantsage_discovery/research/statistical_windows.py#L250) 将 F10 改为 `dimensionless` | 正常 F10 公式数值不变；旧 `source_size_unit` 被 Step 05 拒绝 |
| A4 | **fixed** | F12 unit 改为 `ticks`，描述明确每单位 normalized-flow 的 tick 位移；epsilon 为 `dimensionless`；Step 05 whitelist 同步 | 正常正/负/epsilon 公式对照通过；旧 dimensionless F12 被拒绝 |
| A5 | **fixed** | F12 角色严格为 `buy,sell,buy_reset,sell_reset,depth,mid,tick`；volume 从模板、recipe、依赖闭包、读取、gap 和计数中移除；F10 保留自己的 volume 依赖 | volume absent/valid/NA 三种输入数值均为 16；F12 audit `n_total=2,n_valid=2` 来自窗口 depth；F12 单独规划无 volume 依赖 |

代码中的版本化 dispatch gate 位于
[business_windows.py](../../../quantsage_discovery/research/business_windows.py#L282)、
[statistical_windows.py](../../../quantsage_discovery/research/statistical_windows.py#L481)
和 [execution.py](../../../quantsage_discovery/research/execution.py)。

## 2. 独立正常公式与边界验证

新脚本 [verify_feature_operator_remediation.py](verify_feature_operator_remediation.py)
直接实现 expected 公式，不调用生产的窗口组合 helper：

- 50 个快照定义：`700` 次数值比较通过。
- 384 个已实现业务定义：`5,376` 次数值比较通过。
- F07/F08 的 48 个定义仍为 `pending_semantics`，未伪造数值。
- 目录仍为 432 个唯一业务名称，family 计数
  `8,40,40,120,120,24,24,24,8,8,8,8`。
- 目标范围仍为 `50 snapshot + 432 business + 128 statistical = 610` 个定义。

最新机器证据：[feature-operator-remediation-verification.json](feature-operator-remediation-verification.json)。
其中同时记录代码 SHA-256、A1–A5 实际值、版本映射和最终测试计数。

## 3. 新版定义、缓存与兼容性

| 对象 | 旧版 | 修复版 |
| --- | --- | --- |
| Business provider/template/catalog | `quantsage_business_windows@2.0.0` | `quantsage_business_windows@3.0.0` |
| Business implementation | `business_windows_v2` | `business_windows_v3` |
| Business formula | `gov_bond_l2_business_windows@2` | `gov_bond_l2_business_windows@3` |
| Business audit | `business_window_audit_v2` | `business_window_audit_v3`，新增 `count_basis` |
| Statistical provider/template/catalog/metric docs | `quantsage_statistical_windows@2.0.0` | `quantsage_statistical_windows@3.0.0` |
| Statistical implementation | `statistical_windows_v4` | `statistical_windows_v5` |
| Statistical formula | `quantsage_statistical_descriptions@2` | `quantsage_statistical_descriptions@3` |
| Statistical input policy | `step05_input_whitelist@2` | `step05_input_whitelist@3` |
| Statistical audit | `statistical_window_audit_v2` | `statistical_window_audit_v3` |
| `basic_description` metric set | `@3` | `@4` |
| catch22/tsfeatures metric sets | `@1` | `@2` |

计算身份继续包含精确 Feature definition/input hashes、business v3 ref、统计
implementation、read scope、source hash、gap policy/manifest、runtime tree hash
和输入 result hashes。新定义不会命中旧缓存，旧缓存也不会被标成新结果。

历史兼容：

- 已完成的 v2 business/statistical audit 结果仍可读取和验证；v2 validator 保留。
- 系统不保留 v2/v4 可执行重算实现。旧定义缺缓存而需要重算时，stage 变为
  `BLOCKED`，error code 为 `UNSUPPORTED_IMPLEMENTATION_VERSION`，消息明确要求
  使用历史 cache 或重新创建为当前 catalog 定义。
- 已完成的旧结果不被改成 failed；历史查询路径不依赖当前 Study 活跃状态。
- 新 v3/v5 重复请求命中各自的精确结果；旧定义不会静默执行新算法。

## 4. 合成 artifact 集成

全合成工作区执行：

1. 注册 Step 03 synthetic role inputs、business v3、statistical v5。
2. 冻结 F12 v3 + 1s trailing mean。
3. plan → execute → `read_results` → `study_coverage` → audit/query。
4. F12 当前单位 `ticks` 传播到统计 Feature 和 audit 的 input/output unit。
5. 评估点 20s 的 mean 为独立手算 `400/9`。
6. 第二次同配置 Run 为 `CACHED`，复用同一 v5 result。
7. 冻结 v2/v4 旧实现定义并验证缺缓存重算被明确拒绝。

统计 gap 直接反例同时验证父 audit 与采样 gap 的 ID/evidence 并集。未启动真实
2025-01-06 至 01-10 研究 Run。

## 5. 实际测试命令与计数

关键定向回归：

```bash
PYTHONDONTWRITEBYTECODE=1 /data/src/research/.venv/bin/python -B -m pytest -q \
  -p no:cacheprovider --basetemp=/tmp/qs-feature-operator-remediation-step05-final \
  tests/test_statistical_windows.py tests/test_statistical_backends.py \
  tests/test_feature_operator_remediation_step05.py tests/test_business_windows.py \
  tests/test_feature_operator_remediation_step04.py tests/test_acceptance_remediation.py \
  tests/test_feature_sets.py tests/test_run_planner.py \
  tests/test_research_execution.py tests/test_research_queries.py
# 152 passed, 0 failed, 0 skipped in 37.10s
```

真实 TS2606 单分区缺口回归：

```bash
PYTHONDONTWRITEBYTECODE=1 /data/src/research/.venv/bin/python -B -m pytest -q \
  tests/test_acceptance_remediation.py::test_real_ts2606_gap_invalidates_obi_and_normal_control_then_recovers
# 1 passed, 0 failed, 0 skipped
```

缓存、恢复、v2/v4 版本拒绝定向组合：

```bash
PYTHONDONTWRITEBYTECODE=1 /data/src/research/.venv/bin/python -B -m pytest -q \
  tests/test_research_execution.py::test_new_implementation_identity_does_not_reuse_old_cache_and_reuses_its_own \
  tests/test_research_execution.py::test_prepublication_crash_reconciles_running_attempt_and_resumes_only_unfinished_work \
  tests/test_research_execution.py::test_database_commit_crash_is_idempotent_and_does_not_create_a_new_producer \
  tests/test_feature_operator_remediation_step04.py::test_f12_v3_executes_caches_and_old_v2_recomputation_is_diagnostic \
  tests/test_feature_operator_remediation_step05.py::test_v3_f12_to_v5_statistical_artifact_integration_and_cache \
  tests/test_feature_operator_remediation_step05.py::test_old_v4_statistical_recomputation_is_blocked_in_a_serialized_run
# 6 passed, 0 failed, 0 skipped
```

全量最终运行（需本地 Unix socket 权限，短 basetemp 避免 AF_UNIX 路径上限）：

```bash
PYTHONDONTWRITEBYTECODE=1 /data/src/research/.venv/bin/python -B -m pytest -q \
  -p no:cacheprovider --basetemp=/tmp/qsfull
# 408 passed, 0 failed, 0 skipped, 1 deprecation warning in 105.49s
```

Ruff：

```bash
/data/src/research/.venv/bin/ruff check --no-cache \
  quantsage_discovery scripts tests examples \
  docs/acceptance/2026-11-08/verify_feature_operator_remediation.py
# All checks passed
```

先前的长 basetemp 全量尝试为 `401 passed / 7 failed`，7 项均为 socket 路径
过长；受限沙箱尝试还出现 socket bind 权限错误。它们不是算法失败，已由短路径
非受限最终运行取代，并保留在此以说明环境差异。

## 6. 文件与证据

- 机器复验：[feature-operator-remediation-verification.json](feature-operator-remediation-verification.json)
- 复验脚本：[verify_feature_operator_remediation.py](verify_feature_operator_remediation.py)
- T04 回归：[test_feature_operator_remediation_step04.py](../../../tests/test_feature_operator_remediation_step04.py)
- T05 回归：[test_feature_operator_remediation_step05.py](../../../tests/test_feature_operator_remediation_step05.py)
- Step 04 记录：[RESULTS.md](../../steps/04_business_features/RESULTS.md)
- Step 05 记录：[RESULTS.md](../../steps/05_statistical_features/RESULTS.md)
- 操作记录：`/home/jianl/ops/log.md`

旧审计证据 [FEATURE_OPERATOR_AUDIT.md](FEATURE_OPERATOR_AUDIT.md) 和
[feature-operator-audit.json](feature-operator-audit.json) 未覆盖；其旧脚本在修复后
继续断言错误行为，因此不再作为通过证据，仅作为历史复现材料。

## 7. 仍然开放的限制

- F07/F08 的 48 个 horizon 聚合语义仍未实现。
- 用户提供的经核验 tick/multiplier/unit 元数据仍缺失，不能声称真实 F01/F06/
  F11/F12 数值完成；F12 的 synthetic 单位/公式验证不等于真实行情验证。
- Step 05 retrospective segment-summary 仍 pending。
- 未冻结 2025 五交易日 FeatureSet，未提交 2025-01-06 至 01-10 Run。
- 修复验收不替代用户对 FeatureSet 范围、预算和正式执行的确认。
