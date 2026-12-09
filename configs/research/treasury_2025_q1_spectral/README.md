# 国债期货价格变化与波动强度的全频谱探索

Study：`treasury_2025_q1_spectral_v1`。范围为2025年第一季度，沿用既有Q1数据覆盖元信息中的16个真实合约、57个交易日、682个合约日；不是每个合约都有57日行情。逐合约、交易日、连续交易session分析，不生成连续主力合约。

**当前交付：独立study配置、可用输入FeatureSet、完整频谱特征定义和研究协议。未登记注册表、未提交Run、未计算真实行情PSD。** 全谱算子尚未接入现有框架，`features.json`是明确标记的研究定义，不是可以直接交给现有执行器的FeatureSet。

## 研究目标

不预设市场周期，观察完整傅里叶频谱，回答价格变化的方差分布在哪些频率、波动强弱是否有时间结构，以及这种结构是否跨日重复。允许得到宽带、无明确主频的结论。

收益率指期货价格的对数变化，不是现券到期收益率。此研究不需要现券行情，也不将价格波动换算为收益率基点。PSD表示频率上的二阶统计结构，不能直接说明交易优势或盘口因素的因果贡献。

## 文件及框架边界

| 文件 | 内容 |
|---|---|
| [study.json](study.json) | 原生`study_v1`文档，新study身份、scope和预算 |
| [feature_set.json](feature_set.json) | 原生`feature_set_v1`：mid、tick、spread、quote interval四个已有Step03算子 |
| [features.json](features.json) | 自定义`treasury_spectral_feature_spec_v1`：10条序列、完整PSD、能量与汇总定义 |
| [source.json](source.json) | 独立source绑定，引用原始Q1不可变数据产物 |
| [access_policy.json](access_policy.json) | 新source仅绑定本study的独立split |
| [data_source_manifest.json](data_source_manifest.json) | 原始数据身份不变；新source及access绑定 |
| [split.json](split.json) | Q1探索范围，无最终留出，无模型拟合或预测标签 |
| [run_request.inputs.json](run_request.inputs.json) | 仅四个Step03输入的请求；不是完整PSD请求 |
| [configuration.json](configuration.json) | 文档hash、独立工作目录、执行边界 |
| [verification.json](verification.json) | 实际配置校验记录，不是市场研究结果 |

完整PSD不是现有catch22的频谱质心、低频面积或谱熵。新增序列与曲线产物需要实现网格变换、FFT/Welch、质量与聚合，以及框架注册/执行适配；不使用不存在的template ref冒充已实现功能。现有原生FeatureSet仅包含输入，研究输出另见features.json。

## 输入序列与features

分别在1秒和5秒网格计算，每种5条序列，共10条：

| 序列前缀 | 定义 | PSD含义 |
|---|---|---|
| `mid_tick_increment` | `(mid[t]-mid[t-Δ])/tick[t]` | 价格变化方差的频率分布，tick²/Hz |
| `mid_log_return` | `log(mid[t]/mid[t-Δ])` | 相对价格变化方差的频率分布 |
| `abs_mid_tick_increment` | tick增量的绝对值 | 波动强弱变化的时间结构 |
| `abs_mid_log_return` | 对数收益率的绝对值 | 相对波动强度的时间结构 |
| `squared_mid_log_return` | 对数收益率平方 | 方差强度代理的时间结构，对极值更敏感 |

ID后缀为`_1s`或`_5s`。tick增量与对数收益率是单位/尺度对照，不视为独立证据；绝对值/平方序列PSD的积分是这些代理序列自身的方差，不能当成原收益率方差分解。不把mid价格水平的低频谱直接解释为平稳波动率结构。

## 时钟、有效性和分段

1. 使用source绑定的真实session intervals；origin为session_start，边界为`[start,end)`。session名即使带`CN_STOCK`前缀，也只作不透明ID；不能据名称猜交易时间。
2. 每个网格点向后取最近有效报价，最大age为5秒。两端mid必须有效、正值；bid1不得大于ask1，tick须为正且有已核验metadata。相同timestamp采用已验证的稳定源顺序；缺少确定顺序则拒绝歧义点。
3. 先采样价格，再计算相邻网格增量；缺失后首个有效点没有可连接的前值。报价未变化时合法增量为0；没有报价不能补成0。源缺口、stale/invalid、session/split/合约/tick变化都切断序列，禁止跨缺口作差。
4. 5秒结果从5秒价格端点独立计算，不是每5行抽取1秒收益率；它改变了收益率horizon，不能把两个PSD直接叠加当同一个底层序列的无损采样。若未来对既有序列降采样，需独立定义抗混叠滤波。
5. 1秒采样理论Nyquist为0.5Hz（周期2秒）；5秒为0.1Hz（周期10秒）。靠近Nyquist尤其要检查源更新节奏、tick离散化、stale与零增量占比；采样更快不会创造原行情没有的信息。
6. 已知availability必须传播；当前未知时只作event-time历史回放，标记research_only/availability_unverified，available_time保持null。session/块摘要在分析区间结束后才可发布，不能回填为起点可用。

## 全频谱估计，不指定目标周期

主估计器用Welch：周期Hann窗、每段去均值、50%重叠、单边PSD、`scaling=density`、segment periodogram均值。显式构造窗`get_window('hann', N, fftbins=True)`，避免SciPy版本默认窗变化。运行时记录NumPy/SciPy版本；不是零填充增加“分辨率”。

| profile | 分段时长L | 1s / 5s的nperseg | 最少完整段 | 最短连续增量块时长NΔ | 频率间隔 |
|---|---:|---:|---:|---:|---:|
| `welch_20m` | 1200秒 | 1200 / 240 | 3 | 2400秒 | 1/1200 Hz |
| `welch_60m` | 3600秒 | 3600 / 720 | 2 | 5400秒 | 1/3600 Hz |

最短块还需要块首增量之前的一个有效价格端点。短块跳过并记录原因，不缩短nperseg。各连续块分别估计；同一session、series、profile按完整Welch段数加权平均PSD，不拼接缺口两侧数据。profile及采样间隔不同的谱分别保存，不能直接混合。

保留DC至Nyquist全部频点，但DC的周期为null，不是无限大。每个正频率保存周期`1/f`；当`fL<5`时标记LOW_CYCLE_SUPPORT，表示分段中不足5个周期的解释限制，不把这些点悄悄删除。60分钟分段也不能可靠证明30分钟或更长周期；更低频研究需要另行设计跨session的时间轴。

Welch段重叠，段数不是独立样本数。60分钟profile在某session无足够完整块时报告INSUFFICIENT_DATA；不跨午休凑满长度。

## 能量贡献和候选峰

每条输入、每个profile保存完整曲线：

```text
frequency_hz, period_seconds, psd, bin_power, bin_share,
cumulative_share, power_per_log_frequency, low_cycle_flag
```

`bin_power[k]=PSD[k]×Δf`。`total_power`包括DC；`positive_power`只计正频率。`bin_share`及累计份额以positive_power作分母，DC对应份额为null；单列`dc_share`。离散谱积分采用`sum(PSD)*Δf`，不对DC/Nyquist作梯形半权重。单边谱已折叠负频率，不再乘2。

f50/f90为从低到高累计达到50%/90%能量的第一个正频率。全零或去均值后常量序列的份额、分位频率和峰均为空，报告NO_SPECTRAL_POWER，不制造主频。峰候选取严格内部局部极大值，按PSD降序、频率升序破平局，最多5个，同时保存prominence；端点或平顶不强制产生候选。候选没有显著性含义，不要求每条谱都有主峰。

同时保存`f×PSD(f)`，便于对数频率坐标观察能量密度。对数坐标下看起来宽的频带不代表更多能量，实际贡献始终按线性频率积分；任意后续划带属于探索选择，另记版本，不伪称事前假设。

### 方差核对

另算每个连续块的去均值boxcar FFT periodogram，作为有限样本Parseval控制：

```text
P[k] = c[k] * abs(rfft(x - mean(x)))[k]**2 / (fs*N)
c[k] = 1 at DC and even-N Nyquist; otherwise 2
sum(P)*df = mean((x-mean(x))**2)
```

FFT控制曲线随块长改变频率格点，不能直接跨不同长度块逐bin平均。Welch积分对应各段**Hann平方加权的去均值均方**再平均，与完整session未加权方差并不严格相等；两者都记录，不为凑相等修改PSD。归一化仅在展示谱形时进行，绝对功率始终保留。

## 汇总和结果解释

第一层输出单合约/日/session的PSD及质量。跨日只比较相同series、horizon、profile和session phase；保存日份额的中位数、IQR、贡献天数，并单列绝对能量。不同久期、合约不能直接池化成一个“市场频谱”；低流动性合约跳过也要计入覆盖损失。

至少记录：总/有效网格数、age分位数、零增量占比、缺口/invalid数、块数、可用段数、被跳过块数、有效时长、实际保留时长。保留时长是被接受分段覆盖区间的并集，不累加重叠段长度。峰重复性按交易日查看；没有稳定峰、宽带能量分布也是有效研究结果。

建议后续结果图为全谱PSD、全谱累计能量、绝对值序列PSD、跨日谱形分布；当前没有生成市场结果或示例数值图。置信区间或显著性若扩展，须按日/适当块处理依赖与多重搜索，不能把重叠Welch段当独立证据。Q1无final holdout，不能声称独立样本外验证。

## 校验与后续执行

在仓库根目录运行纯配置校验，不打开注册表，不读价格Parquet：

```bash
python scripts/validate_treasury_spectral_study.py
```

校验包含原生study/FeatureSet/request/split契约、引用hash、模板存在性、source与access绑定、scope一致性、谱参数及序列依赖。它不执行FFT/Welch，也不保证真实产物覆盖或价格质量。

完整数值实现的验收应包含：已知单频/双频信号、偶数/奇数长度Parseval、白噪声宽带、常量/全零/短样本、缺口和session边界、tick变化、时效/availability、重复时间戳、分块身份与可复现性。必须区分合成检验与真实市场发现。

后续登记或计算使用`configuration.json`中的独立workspace；原source/study/split/FeatureSet不改写。完整PSD执行需要先实现features.json所列算子和产物契约；`run_request.inputs.json`只能生成四项输入，不能用输入Run COMPLETE冒充频谱研究完成。

## 方法来源

- [SciPy Welch](https://docs.scipy.org/doc/scipy/reference/generated/scipy.signal.welch.html)：分段平均、密度单位与单边谱。
- [SciPy Periodogram](https://docs.scipy.org/doc/scipy/reference/generated/scipy.signal.periodogram.html)：完整块periodogram对照。
- [项目时间与数据契约](../../../docs/COMMON_CONTRACTS.md)：真实合约、session、availability、血缘和统计独立性。
