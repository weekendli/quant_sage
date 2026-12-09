# 可执行基线：Step 3–5 → Step 7，约 60 分钟持仓背景

增加有符号 30 分钟 mid 涨跌幅的对照配置见 [涨跌幅观测 v2](pct_return_v2/README.md)。

这是用户选择的**现有算子基线版**：不修改算法，不加入未来结果。统一入口为 [pipeline.yaml](pipeline.yaml)，由仓库内 [执行脚本](../../../../scripts/run_trend60_baseline.py) 读取。它是本地编排配置，不直接传给 `quantsage run --config`。

## 已落实的配置

- 22 个 Feature definition：Step3为9项、Step4为7项、Step5为6项；16项显式选中输出，其余按依赖计算。
- 覆盖原Q1的12个产品/生命周期组、16个真实合约，逐合约生成 [requests](requests/T2506.json)，合计682个合约日。不会把不同合约混进同一HMM。
- 新 FeatureSet `treasury_trend60_supported_v1@1`；新Study、source及walk-forward split均独立。原@2、原12个run、原禁止拟合的split不变。
- 新split将Q1明确作为development研究范围，允许以前序日期拟合；无final holdout，不输出独立预测效果结论。
- 执行注册表默认 `artifacts/research/trend60_baseline_v1/registry.duckdb`，不连接主owner，不需停服务。

原12个run只是相同数据范围的来源映射，不含新增15/30m特征。首次执行会重新计算新请求所需的features；不冒充复用旧run中的不存在结果。缓存只按当前注册表中可验证的身份复用。

## Step3–5与七个HMM观测的映射

| 观测item | 实际配方 | 判断轴与限制 |
|---|---|---|
| price_move_30m | Step3 mid/tick → Step4 30m端点位移 | 中期方向 |
| price_move_15m | Step3 mid/tick → Step4 15m端点位移 | 跨尺度方向；与30m可能相关 |
| price_move_dispersion_15m | Step4 1m位移 → Step5过去15m的std | 位移离散度，不是标准RV |
| depth_median_5m | Step3参考深度 → Step5过去5m的median | 容量背景 |
| depth_iqr_15m | Step3参考深度 → Step5过去15m的IQR | 绝对容量离散度，不是相对IQR |
| obi_broad_mean_5m | Step3 d5 OBI → Step4过去5m快照均值 | 持续盘口压力；d5不是固定五档 |
| positive_move_share_15m | Step4 1m位移 → Step5过去15m正值占比 | 方向持续度诊断，不是路径效率 |

Step5按5s网格取样、每5s评估、上游最大age=5s，要求窗口内完整样本：5m为60点，15m为180点，30m为360点。1m位移在5s网格上重叠，正值占比与std的观测不独立。

另外保存price_move_5m、当前mid、过去30m的mid min/max、spread、quote interval、touch OBI、3s coverage及size cost，供原单位诊断和执行过滤。**尚未实现五轴综合评分、区间位置比值或复合事件执行器。**

## 与上一版七项设计的差异

| 尚缺算子 | 本版处理 |
|---|---|
| path_efficiency_30m | 不计算；正值占比只表示方向占比，不作为等价替代 |
| depth_relative_iqr_15m | 仅交付绝对depth IQR，不声称已除以median |
| range_position_30m | 交付mid/min/max原料，不生成位置比值；当前min/max包括统计窗口当前端点，与“历史边界排除当前点”的设计也有区别 |

历史回撤、下行波动、恢复速度、压力价格背离以及时间背景标签暂未作为新增计算项交付。交易时段在scope/session元数据中保留，不进入HMM。上述缺项均未隐藏进别名。

## Step7参数

1m网格；max age=5s；过去60m因果median/MAD归一化，至少30个历史有效点；clip[-6,6]。3状态diag Gaussian HMM，10次初始化、200次迭代、seed42。概率>0.70连续3点确认（首末相差2m），状态切换还需距上次确认至少5m。7维下不启用PCA。

每真实合约以前40个交易日范围内的数据训练，至少20个有效交易日；每日重训，仅推断后续日，缺模型skip_day。不使用未来收益、未来平滑或全季度模型回填。60m持仓是配置的研究目标，不是本脚本会执行的交易或退出逻辑。

30m位移加上约30m normalization预热，每session可能约一小时后才有完整向量。5s时效与完整窗口要求可能使稀疏合约覆盖不足。位移方向与rolling Z的正负分别解释；近常量正值占比等维度也可能触发零MAD无效，不自动删除或替换它们。

## 使用方法

在仓库根目录使用已具备本项目依赖及NumPy的Python。以下命令独立执行；本次交付未启动季度计算。

仅检查配置、引用hash和schema，不打开注册表：

```bash
python scripts/run_trend60_baseline.py \
  --config configs/research/treasury_2025_q1/trend60_baseline/pipeline.yaml \
  --action validate
```

在默认独立注册表安装内置catalog、注册元数据、冻结FeatureSet并生成计划；不会提交数值任务。source验证会读取文件计算hash，不是纯JSON检查：

```bash
python scripts/run_trend60_baseline.py \
  --config configs/research/treasury_2025_q1/trend60_baseline/pipeline.yaml \
  --action prepare
```

建议先执行一个历史较完整的合约，计算整个Q1的Step3–5结果，再执行该合约Step7：

```bash
python scripts/run_trend60_baseline.py \
  --config configs/research/treasury_2025_q1/trend60_baseline/pipeline.yaml \
  --action features --instrument T2506

python scripts/run_trend60_baseline.py \
  --config configs/research/treasury_2025_q1/trend60_baseline/pipeline.yaml \
  --action regimes --instrument T2506
```

`regimes`不会补算未完成的上游；输入必须COMPLETE。每个动作都会检查/准备元数据及计划，并可能幂等提交相同请求；仅features/all会执行上游数值计算。上游失败时保存失败状态并停止，不能继续发布HMM结果。

明确需要全范围计算时，省略instrument并使用all：

```bash
python scripts/run_trend60_baseline.py \
  --config configs/research/treasury_2025_q1/trend60_baseline/pipeline.yaml \
  --action all
```

支持重复 `--instrument` 选择多个合约。`--workspace /absolute/path`可切换独立工作目录；不同目录各自拥有完整元数据与结果，不是只切换输出路径。一次只运行一个脚本实例，已有Registry锁会拒绝竞争writer。保留同一配置重复执行以恢复/复用；修改冻结配方需使用新版本，不能覆盖旧身份。

## 产物与检查

工作目录保存 `receipt.<action>.json`；Step3–5完成后自动生成 `resolved/regime.<instrument>.json`，其中step05_run_refs是实际提交返回的run ID，没有占位符。此文件可供现有detector CLI审阅和使用，但执行时仍须遵守单writer约束。

`resolved/regime_result.<instrument>.json`记录Step7返回值与产物引用。检查RegimeState/Transition/Episode及质量报告，特别是有效向量、零MAD、coverage、训练有效天数和MODEL_UNAVAILABLE原因。run COMPLETE仅表示执行流程完成，不保证模型可用或市场可预测。

2512只有11日数据，按20日门槛应报告历史不足，不为凑结果降低门槛。短历史日期、稀疏合约也可能skip_day。事件配置不在本次编排中执行；Step6保持独立，下游按当时可用状态关联。

## 已做验证

在临时独立注册表完成真实source引用校验、22项配方冻结及16个合约执行计划：全部READY，blocked=0、diagnostics=0，682个合约日。这个结果是计划可执行证据，不是全季度数值结果、HMM收敛或预测效果证据。自动化验证记录见 [verification.json](verification.json)。
