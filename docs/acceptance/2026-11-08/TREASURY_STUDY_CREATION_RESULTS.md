# 2025 国债期货 Study / FeatureSet 创建结果

本次已在现有 Web UI 使用的正式 Registry 中创建并读回对象；仅注册、冻结配置和检查计划，**未提交 Run、未计算研究特征**。

| 对象 | 当前引用/状态 |
| --- | --- |
| Study | `treasury_2025_3plus5_low_redundancy`，revision 2，active |
| FeatureSet | `treasury_low_redundancy_v1@2`，frozen，26 定义项 |
| 研究目标 | 16 项 active backlog；10 项内部依赖 parked，不加入搜索维度 |
| DataSource | `cffex_treasury_l2_20250106_20250115@1`，32 合约日分区，已绑定限定范围的用户 tick metadata |
| Registry | `/data/src/quant_sage/artifacts/research/registry.duckdb` |
| Owner | `/run/quantsage-research/owner.sock` |

## 范围与规则

- 四合约：TS2503、TF2503、T2503、TL2503。
- 校准：2025-01-06、07、08；观察：01-09、10、13、14、15。
- 只允许上午/下午连续 session；64 个合约/session scopes。
- all/calibration/observation 三份独立 split refs；只有 calibration 标记允许拟合，observation 不作为 final holdout。
- Study evaluation guide 固定筛选规则、优先级、16 目标/10 依赖清单，并引用不可变 selection snapshot。
- 原始全量源、行情 Parquet 与用户原 metadata 均未改写；scoped source index 仅暴露这 32 个合约日。
  原始 gap 证据复用，summary 保持父级 snapshot 语义，未假称为本次范围的重新汇总。

## 实际计划检查

| 范围 | 状态 | partitions | 目标 work units | 依赖 work units | 总 work units | blocked |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| all | READY | 32 | 1,024 | 640 | 1,664 | 0 |
| calibration | READY | 12 | 384 | 240 | 624 | 0 |
| observation | READY | 20 | 640 | 400 | 1,040 | 0 |

预算为 `max_work_units=2000`、`max_partitions=40`、`max_concurrent_jobs=1`。
work units 是定义×session 工作单元，不是样本行数或独立样本量。
计划的 `source_gaps=0` 表示没有缺失输出分区诊断，不代表不存在行级 gap；后者计算时仍按证据传播。
这些预算不代表 OS 已硬性限制 CPU/内存。

## 校验与历史版本

实际完成：source schema/ref/hash 校验、32 合约日 tick 覆盖、scoped reader 拒绝范围外日期、
26 项 Feature 冻结和单位读回、16/10 backlog 分离、Study 关联、三份计划预算准入、Run 列表为空。
F10 单位 dimensionless、价格 std 为 ticks、深度 IQR 为 source_size_unit、catch22 为各自具体单位。

首次创建时，正在运行的 owner 尚保留旧单位解析，产生了未使用的 `treasury_low_redundancy_v1@1`。
确认无活动 Run 后重启既有 owner/Web UI 加载已修复代码，创建 @2；@1 未被 Study 或 Run 使用，保留作审计历史。
随后 Study revision 2 将选择规则 ref 固定到不可变快照。已有冻结对象没有被覆盖。
owner 与 Web UI 服务均 active，Web 首页 HTTP 200。

## 可检查产物

- [创建回执](../../../artifacts/research/studies/treasury_2025_3plus5/creation_receipt.r2.json)
- [Study 读回](../../../artifacts/research/studies/treasury_2025_3plus5/study.registered.r2.json)
- [冻结 FeatureSet](../../../artifacts/research/studies/treasury_2025_3plus5/feature_set.frozen.json)
- [DataSource](../../../artifacts/research/studies/treasury_2025_3plus5/source.registered.json)
- [具体 Feature 定义](../../../artifacts/research/studies/treasury_2025_3plus5/feature_definitions.json)
- [最终读回验证](../../../artifacts/research/studies/treasury_2025_3plus5/readback_verification.json)
- [全范围计划](../../../artifacts/research/studies/treasury_2025_3plus5/plan.all.r2.json)
- [校准计划](../../../artifacts/research/studies/treasury_2025_3plus5/plan.calibration.r2.json)
- [观察计划](../../../artifacts/research/studies/treasury_2025_3plus5/plan.observation.r2.json)
- [创建脚本](create_treasury_3plus5_study.py)：只含 prepare/register/plan，无 Run submit/execute 调用。

下一步可按保存的 request 创建计算 Run；本次没有执行该动作。经验低相关性仍未测量。
