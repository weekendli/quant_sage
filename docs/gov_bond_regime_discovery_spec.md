# 国债期货 Market Regime Discovery Specification
## Statistical Regime Detection with Gaussian HMM / Markov-Switching

---

# 0. 目标

本规格用于在已有国债期货 Market-State Factors 与 Event Engine 之上，构建一个 **统计学 Regime Discovery Engine**。

Regime 与 Event 必须分开：

\[
\boxed{Event = 短期异常 / innovation / shock}
\]

\[
\boxed{Regime = 一段时间内持续存在的统计生成机制}
\]

因此：

- Event 关注“当前是否异常”；
- Regime 关注“当前属于哪一种持续状态”；
- Event 可以发生在任何 Regime 中；
- Regime transition 不要求出现一个极端 point event。

第一版目标是把高维 Market-State Factors 压缩成少数可解释的隐藏状态，并输出：

```text
regime_id
regime_name
regime_probability
regime_duration
transition_probability
```

---

# 1. 核心统计模型

第一版推荐：

\[
\boxed{Gaussian Hidden Markov Model}
\]

记观测状态向量：

\[
X_t \in \mathbb{R}^p
\]

隐藏 Regime：

\[
S_t \in \{1,\ldots,K\}
\]

状态转移：

\[
P(S_t=j|S_{t-1}=i)=P_{ij}
\]

观测分布：

\[
X_t|S_t=k \sim \mathcal N(\mu_k,\Sigma_k)
\]

其中：

- `X_t`：当前低维 Market-State feature vector；
- `S_t`：隐藏市场 regime；
- `mu_k`：第 k 个 regime 的平均状态；
- `Sigma_k`：第 k 个 regime 的协方差；
- `P_ij`：状态转移概率。

Regime 的关键特征是 persistence，而不是单点极端。

---

# 2. 为什么选择 HMM

第一版优先 HMM，而不是 KMeans / Isolation Forest / Deep Learning，原因：

1. 显式建模时间依赖；
2. Regime 有持续性；
3. 输出 posterior probability；
4. 学习 transition matrix；
5. 可计算 expected duration；
6. 参数可解释；
7. 计算量可控；
8. 支持在线 filtering；
9. 可以和 Event Engine 清晰分工。

KMeans 只能回答“当前点像哪个 cluster”；HMM 可以回答“考虑上一状态后，当前最可能属于哪个持续性 regime”。

---

# 3. Regime Engine 输入

不要直接输入全部 432 个 factors。

第一版推荐 6–12 个低冗余、经济含义明确的状态变量，覆盖：

```text
Liquidity
Directional Pressure
Fragility
Activity
Impact
```

推荐第一版输入 8 个代表性 factor：

```text
spread_ticks__h3s
min_coverage__d2__q50__h3s
obi__d1__h3s
capacity_imb__d2__q50__h3s
active_flow_imb__h3s
walk_cost_asym__q50__h3s
volume_to_depth__h3s
flow_impact_eff__h3s
```

可选扩展：

```text
wobi__d2__h3s
fill_dist_asym__q50__h3s
size_spread__q50__h3s
mid_move_ticks__h3s
```

不要一开始把多个高度相关的 space / size / horizon 全部塞入 HMM。

---

# 4. Sampling Frequency

Event Engine 推荐 1s；Regime Engine 第一版推荐：

\[
\boxed{3s}
\]

原因：

- Regime 不需要捕捉每个 1s shock；
- 3s 可以过滤大量 microstructure noise；
- 仍足够快地识别短线市场状态；
- 减少 HMM transition 抖动。

推荐：

```text
Event Engine: 1s
Regime Engine: 3s
```

后续如需多尺度，可再增加慢速 Regime（例如 1m），第一版不实现。

---

# 5. 输入标准化

进入 HMM 前必须 robust standardize。

对 feature j：

\[
Median_{j,t}=median(X_{j,t-W:t})
\]

\[
MAD_{j,t}=median(|X_{j}-Median_{j,t}|)
\]

\[
Z_{j,t}=\frac{X_{j,t}-Median_{j,t}}{1.4826\cdot MAD_{j,t}}
\]

Regime baseline 推荐：

\[
\boxed{W=30m}
\]

第一版：

```yaml
regime_normalization:
  method: robust_z
  baseline_window: 30m
  min_obs: 300
```

Regime baseline 应明显长于 Event baseline：

```text
Event baseline = 5m
Regime baseline = 30m
```

原因：如果 normalization window 太短，会把新 regime 自己迅速归一化成“正常”，从而失去 regime 区分。

---

# 6. 极端值处理

为了防止极端事件把 HMM 训练成“outlier regime”，标准化后做 winsorization：

\[
Z_t^*=clip(Z_t,-6,+6)
\]

第一版：

```yaml
winsorize:
  lower: -6
  upper: 6
```

不要删除事件；保留 stress 信息，但限制极端值对参数的影响。

---

# 7. Optional PCA

如果输入 feature 数量超过 12，建议先 PCA：

\[
X_t=\Lambda F_t+\epsilon_t
\]

第一版规则：

```yaml
pca:
  enabled_if_features_gt: 12
  explained_variance_target: 0.85
  max_components: 6
```

如果只有 6–10 个精心选择的 feature，不做 PCA，以保留可解释性。

---

# 8. HMM 状态数 K

第一版：

\[
\boxed{K=3}
\]

三个状态通常足够表达：

```text
BALANCED / NORMAL
DIRECTIONAL / ACTIVE
LIQUIDITY_STRESS / FRAGILE
```

注意：HMM state id 本身没有经济含义，必须根据 state centroid 事后命名。

后续候选：

\[
K\in\{2,3,4,5\}
\]

模型选择同时看：

```text
BIC
AIC
Out-of-sample log likelihood
State stability
Economic interpretability
Minimum occupancy
```

不能只看 likelihood。

---

# 9. Covariance Structure

第一版推荐：

\[
\boxed{diagonal\ covariance}
\]

即：

```yaml
covariance_type: diag
```

原因：参数少、稳定、降低高维协方差奇异和过拟合风险。

后续只有在输入已经压缩到很低维、并且 OOS 验证显著改善时，才测试 full covariance。

---

# 10. HMM 初始参数

```yaml
hmm:
  n_states: 3
  covariance_type: diag
  n_init: 10
  max_iter: 200
  tol: 1e-4
```

- `n_init=10`：多次随机初始化，选最高 likelihood；
- `max_iter=200`：EM 最大迭代；
- `tol=1e-4`：收敛阈值。

---

# 11. Transition Matrix 初始化

初始化为高 self-transition：

\[
P_0=
\begin{bmatrix}
0.95&0.025&0.025\\
0.025&0.95&0.025\\
0.025&0.025&0.95
\end{bmatrix}
\]

模型训练后允许更新。

该初始化表达：

> Regime 应持续存在，而不是每个采样点随机切换。

---

# 12. Expected Regime Duration

如果 self-transition probability 为 `P_kk`：

\[
E[D_k]=\frac{1}{1-P_{kk}}
\]

sampling = 3s 时，例如：

\[
P_{kk}=0.95
\]

则：

\[
E[D]=20\ steps=60s
\]

这是判断 regime 是否合理的重要健康指标。

---

# 13. 在线 Regime Probability

实时使用 filtering probability：

\[
p_{k,t}=P(S_t=k|X_{1:t})
\]

当前状态：

\[
\hat S_t=\arg\max_k p_{k,t}
\]

Regime confidence：

\[
Confidence_t=\max_k p_{k,t}
\]

第一版解释：

```text
< 0.60       uncertain
0.60–0.75    weak
0.75–0.90    confident
>= 0.90      strong
```

Posterior probability 只表示“在当前模型假设下”的状态置信度，不代表绝对真实概率。

---

# 14. Probability Margin

定义最高和第二高 posterior 的差：

\[
Margin_t=P_{(1),t}-P_{(2),t}
\]

例如：

```text
0.90 vs 0.05 -> margin 0.85 -> clear
0.45 vs 0.40 -> margin 0.05 -> ambiguous / transition
```

推荐同时输出 `regime_probability` 与 `probability_margin`。

---

# 15. Regime Transition Confirmation

不能因为单点状态概率略微领先就触发 transition。

新状态 j 必须满足：

\[
P(S_t=j)>0.70
\]

并连续 2 个 sampling points。

3s sampling 下，相当于至少 6s confirmation。

第一版：

```yaml
transition_confirmation:
  probability_threshold: 0.70
  consecutive_points: 2
```

---

# 16. Minimum Regime Duration

第一版：

\[
\boxed{D_{min}=9s}
\]

即至少 3 个 3s observations。

类似：

```text
A -> B -> A
```

如果 B 只出现一个采样点，优先视为 transition noise，而不是完整 regime。

---

# 17. 实时与离线状态路径

实时环境只能使用：

```text
filtered probability
```

离线研究可以额外输出：

```text
Viterbi path
smoothed posterior
```

但必须明确：

- Filtered state：可用于实时；
- Smoothed/Viterbi state：使用未来信息，只能事后研究。

禁止把 smoothed state 放入实时 backtest feature。

---

# 18. State Labeling

HMM 原始输出只保留：

```text
state_0
state_1
state_2
```

对每个 state 计算 centroid：

\[
\mu_k=E[X_t|S_t=k]
\]

再根据 feature profile 命名。

## BALANCED

典型特征：

```text
spread normal
coverage high
OBI near 0
active flow near 0
walk asym near 0
impact low/moderate
```

## DIRECTIONAL

典型特征：

```text
|active_flow_imb| high
|OBI| high
|capacity_imb| high
mid move aligned with flow
```

## LIQUIDITY_STRESS

典型特征：

```text
spread high
min_coverage low
size_spread high
volume_to_depth high
flow_impact_eff high
```

---

# 19. Regime 与方向分开

Regime 不等于涨跌趋势。

更准确：

\[
\boxed{Regime = 市场生成机制}
\]

\[
\boxed{Direction = Regime 内部的方向属性}
\]

例如同一个 DIRECTIONAL regime，可以：

```text
direction = +1
direction = -1
```

这样不必把 `DIRECTIONAL_UP` 与 `DIRECTIONAL_DOWN` 强行拆成两个 HMM states。

建议额外输出 `direction_score`，例如由标准化后的：

```text
OBI
CapacityImbalance
ActiveFlowImbalance
```

计算简单均值或固定权重线性组合。

---

# 20. Regime Transition Event

旧状态：

\[
S_{t-1}=i
\]

新状态：

\[
S_t=j,\quad i\neq j
\]

且满足 posterior 与 confirmation 条件，则输出：

```text
REGIME_TRANSITION
```

Regime transition 属于 Regime Engine 输出，不与 Robust Z 的 Point Event 混淆。

---

# 21. Event Engine 与 Regime Engine 组合

Event Engine：

\[
Event_t=f(RobustZ,CUSUM)
\]

Regime Engine：

\[
Regime_t=f(HMM)
\]

最终解释层：

\[
MarketStatus_t=(Regime_t,Event_t)
\]

例如：

```text
Regime:
  LIQUIDITY_STRESS
  confidence = 0.87

Event:
  BUY_FLOW_SHOCK
  strong = true
```

同一个 event 在不同 regime 下含义不同。

---

# 22. 推荐 Pipeline

```text
L2 Market Data
      ↓
Feature Engine
      ↓
Space × Size × Time Factors
      ↓
3s Representative State Vector
      ↓
Robust Normalization (30m)
      ↓
Winsorize [-6,+6]
      ↓
Gaussian HMM
      ↓
Filtered Posterior Probability
      ↓
Transition Confirmation
      ↓
Regime State
```

并行：

```text
1s Factor
   ↓
Robust Z / CUSUM
   ↓
Event Engine
```

最后：

```text
Event + Regime
      ↓
Market State Interpreter
```

---

# 23. Training Window

HMM 不建议只用几分钟数据训练。

第一版：

\[
\boxed{minimum=20\ trading\ days}
\]

推荐：

\[
\boxed{preferred=40\ trading\ days}
\]

训练样本需覆盖：

```text
正常日
高波动日
低流动性日
单边趋势日
事件日
不同盘中时段
```

---

# 24. Walk-Forward Training

用于历史 backtest 时禁止全样本训练后再回看历史。

推荐：

```text
Train: previous 40 trading days
Infer: next 1 trading day
Roll forward: 1 day
```

即：

\[
Train_{t-40d:t-1}\rightarrow Infer_t
\]

---

# 25. Refit Frequency

第一版：

\[
\boxed{1\ trading\ day}
\]

每日收盘后重新训练或更新。

盘中：

- 参数固定；
- 只做 filtering；
- 不重新估计完整 HMM。

这样模型更稳定，也更容易复现。

---

# 26. State Label Stability

HMM 每次训练后的 state id 可能 permutation。

例如：

```text
yesterday state_0 = BALANCED
today state_0 = STRESS
```

不能直接使用 state index 作为长期身份。

推荐根据新旧 state centroid 距离：

\[
d_{kj}=\|\mu_k^{new}-\mu_j^{old}\|
\]

做最小成本匹配；可使用 Hungarian assignment。

---

# 27. Regime Occupancy

\[
Occupancy_k=\frac{\#\{t:S_t=k\}}{T}
\]

第一版健康检查：

```text
minimum occupancy >= 5%
```

如果某 state occupancy < 1%，通常说明：

- K 太大；
- state 是 outlier bucket；
- covariance 过拟合；
- 初始化不稳定。

Regime 不应只是少数 extreme events。

---

# 28. Regime Persistence

计算：

\[
P_{kk}
\]

和：

\[
E[D_k]=\frac{1}{1-P_{kk}}
\]

第一版期望：

```text
median regime duration > 15s
```

更理想的短线 regime：

```text
30s ~ several minutes
```

如果状态平均只有 3–6s，模型更像 clustering，而不是 regime detection。

---

# 29. Transition Matrix 健康检查

输出完整：

\[
P=[P_{ij}]
\]

检查：

1. diagonal 是否明显大于 off-diagonal；
2. 是否存在不合理快速来回切换；
3. 是否有 state 几乎无法进入/退出；
4. transition matrix 是否跨训练窗口稳定。

---

# 30. Regime 评价指标

Regime 没有天然 ground truth，不以 classification accuracy 为主。

## 30.1 Out-of-Sample Log Likelihood

\[
LL_{OOS}=\log P(X_{test}|Model)
\]

越高越好，但必须配合复杂度控制。

## 30.2 Persistence

记录：

```text
mean duration
median duration
p90 duration
```

## 30.3 Occupancy

每个 state 不能过于稀有。

## 30.4 Transition Stability

比较不同 rolling training windows 的：

```text
transition matrix
state centroid
duration
```

## 30.5 Economic Separation

不同 states 在核心 factor 上应有明显差异。

例如：

\[
E[Spread|Stress]>E[Spread|Balanced]
\]

\[
E[Coverage|Stress]<E[Coverage|Balanced]
\]

## 30.6 Future Response Separation

研究阶段验证：

\[
P(Response_{t+h}|Regime_t)
\]

是否在不同 regime 下显著不同。

例如：

\[
E[|MidMove_{10s}||Stress] > E[|MidMove_{10s}||Balanced]
\]

未来 response 只用于研究验证，不能进入实时 regime feature。

---

# 31. K 优化方案

测试：

\[
K\in\{2,3,4,5\}
\]

每个 K 记录：

```text
BIC
AIC
OOS log likelihood
minimum occupancy
median duration
transition entropy
economic separation
```

选择原则：

> 在较小 K 中，选择能够产生稳定且可解释状态的最小 K。

---

# 32. Sampling Optimization

候选：

```text
1s
3s
5s
10s
```

第一版：3s。

比较：

```text
transition frequency
median regime duration
OOS likelihood
state stability
```

若 1s 下切换过快，sampling 太快；若 10s 下重要变化明显延迟，sampling 太慢。

---

# 33. Normalization Window Optimization

候选：

```text
15m
30m
60m
time-of-day historical baseline
```

第一版：30m。

如果早盘长期被识别成 Stress，说明需要 time-of-day normalization。

---

# 34. Feature Selection Optimization

第一版不做大规模自动 feature selection。

步骤：

1. 从 8–12 个经济明确 feature 开始；
2. 检查 correlation；
3. 若 |rho| > 0.90，只保留一个代表；
4. 检查 state separation；
5. 删除对 regime 无区分度的 feature。

避免大量相近 space/size/horizon 同时进入 HMM。

---

# 35. 第二阶段升级：Markov-Switching Regression

如果目标是研究“Flow → Impact 关系是否随 regime 改变”，可升级：

\[
r_t=\beta_{S_t}Q_t+\epsilon_t
\]

其中：

\[
\beta_{S_t}
\]

随 regime 变化。

例如：

```text
Normal: lambda low
Stress: lambda high
```

适合：

- price-impact regime；
- volatility regime；
- liquidity sensitivity regime。

不作为第一版。

---

# 36. 第二阶段升级：State-Space Trend

如果目标不是离散 regime，而是连续趋势：

\[
z_t=\phi z_{t-1}+\eta_t
\]

\[
X_t=\Lambda z_t+\epsilon_t
\]

使用 Kalman Filter / Dynamic Linear Model。

区别：

```text
HMM -> 离散 regime
Kalman -> 连续 latent trend
```

第一版仍优先 HMM。

---

# 37. Regime Engine 输出 Schema

推荐输出：

```text
TRADINGDATE
UNIX
SYMBOL
regime_id
regime_name
regime_probability
second_best_probability
probability_margin
regime_start_time
regime_duration_seconds
transition_flag
previous_regime_id
direction_score
liquidity_score
fragility_score
model_version
training_start
training_end
```

---

# 38. Regime Transition 与 Event 的联动

当 transition confirmed 后，同时查询 Event Engine：

```text
event_near_transition = True / False
```

第一版可定义：

\[
|t_{event}-t_{transition}|\le10s
\]

用于后续研究：

> Regime transition 是否通常由 point event 触发？

---

# 39. 推荐初始配置

```yaml
regime_engine:
  sampling_interval: 3s

  features:
    - spread_ticks__h3s
    - min_coverage__d2__q50__h3s
    - obi__d1__h3s
    - capacity_imb__d2__q50__h3s
    - active_flow_imb__h3s
    - walk_cost_asym__q50__h3s
    - volume_to_depth__h3s
    - flow_impact_eff__h3s

  normalization:
    method: robust_z
    baseline_window: 30m
    min_obs: 300
    clip:
      lower: -6
      upper: 6

  hmm:
    n_states: 3
    covariance_type: diag
    n_init: 10
    max_iter: 200
    tol: 1e-4

  transition_initialization:
    self_transition: 0.95

  transition_confirmation:
    probability_threshold: 0.70
    consecutive_points: 2

  regime_confidence:
    uncertain_below: 0.60
    confident_above: 0.75
    strong_above: 0.90

  minimum_regime_duration: 9s

  training:
    minimum_history: 20d
    preferred_history: 40d
    refit_frequency: 1d
    walk_forward: true

  model_selection:
    state_candidates: [2, 3, 4, 5]

  evaluation:
    - out_of_sample_log_likelihood
    - state_occupancy
    - median_regime_duration
    - transition_stability
    - economic_separation
    - future_response_separation
```

---

# 40. 参数优化顺序

严格建议：

```text
1. 固定 K=3
2. 固定 sampling=3s
3. 固定 normalization=30m
4. 检查 state occupancy
5. 检查 state duration
6. 检查 economic separation
7. 检查 OOS likelihood
8. 调整 feature set
9. 调整 K
10. 调整 sampling
11. 最后才调整 covariance structure
```

不要一开始同时搜索全部参数。

---

# 41. 第一版验收标准

一个可接受的 Regime Model 至少满足：

## Occupancy

每个 state：

\[
Occupancy>5\%
\]

## Persistence

median regime duration：

\[
>15s
\]

更理想：30s 到数分钟。

## Transition

transition matrix diagonal 明显占优。

## Confidence

大部分非 transition 时段：

\[
max\ posterior>0.70
\]

## Interpretability

不同 states 至少在 2–3 个核心 factor 上有显著统计差异。

## Stability

不同 walk-forward training windows 下，state centroid 和 transition structure 不应频繁完全重排。

---

# 42. 最终职责

Event Engine：

\[
\boxed{RobustZ + CUSUM}
\]

回答：

> 刚刚有什么异常？

Regime Engine：

\[
\boxed{Gaussian HMM}
\]

回答：

> 市场现在稳定地处于什么统计状态？

最终：

\[
\boxed{MarketStatus_t=(Regime_t,Event_t)}
\]

---

# 43. 一句话原则

\[
\boxed{Event 看 innovation，Regime 看 persistence。}
\]

第一版 Regime Engine 的目标不是追求复杂，而是让状态：

```text
稳定
持续
可解释
可复现
与未来 response 有统计区分度
```

只有满足这些条件，Regime 才值得进入后续 Market-State Interpreter。
