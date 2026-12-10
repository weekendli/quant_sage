# 2025 国债期货 FeatureSet：8 交易日、3 日校准 + 5 日观察

本文件名沿用历史五日提案；当前范围已由用户确认扩展为 8 个连续交易日。

状态：**Study 已创建，FeatureSet @2 已冻结，scoped 数据源已绑定；经验相关性未测，未提交 Run。**

当前对象：Study `treasury_2025_3plus5_low_redundancy`（revision 2），
FeatureSet `treasury_low_redundancy_v1@2`。三份计划均 READY；详见
[创建结果](acceptance/2026-11-08/TREASURY_STUDY_CREATION_RESULTS.md)。

当前以 [低冗余 FeatureSet v1](FEATURE_SET_LOW_REDUNDANCY_V1.md) 为计算与搜索目标：

- **16 个研究维度**：4 快照 + 8 业务 + 4 统计。
- **10 个内部依赖**：draft 合计 26 定义项，依赖不进入搜索矩阵。
- 校准日为 2025-01-06、07、08；五个观察日为 01-09、10、13、14、15。
- TS2503/TF2503/T2503/TL2503，按真实合约与连续 session 计算。
- 7 个目标依赖 tick；用户元数据已绑定到 `cffex_treasury_l2_20250106_20250115@1`。
- 经验筛选仅用三个校准日，后五个交易日观察冻结集合；尚未计算相关性。

可审阅文件：

- [16 项名单、去重理由和低相关筛选规则](FEATURE_SET_LOW_REDUNDANCY_V1.md)。
- [FeatureSet 配置](examples/treasury_low_redundancy_v1.feature_set.json)：与冻结 @2 对应；实际读回见创建结果。
- [目标/依赖/432 库项选择映射](examples/treasury_low_redundancy_v1_selection.json)。

[完整 v2 提案](FEATURE_SET_2025_FIVE_DAYS_FULL_V2.md) 和
[原 432 项清单](examples/treasury_2025_five_days_inventory.json) 保留为历史目标/扩展参考；
其中“完整 610 项”“全部保留”等要求已由本版替代，不作为本次默认计算范围。
原始 432 catalog 和算法公式不删除、不改写。

A1–A5 的实现修复与独立验收已由 [修复结果](acceptance/2026-11-08/FEATURE_OPERATOR_REMEDIATION_RESULTS.md) 记录；
本次已完成 scoped metadata 绑定、Study/FeatureSet 创建及实际 DAG/预算准入，未启动研究计算。
本版未选 F07/F08，不以其语义决策阻塞当前 16 项。
详见 [8 日预检记录](acceptance/2026-11-08/treasury-eight-day-preflight.json)。
