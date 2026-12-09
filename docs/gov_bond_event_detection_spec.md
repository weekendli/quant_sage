# 国债期货 Market Event Detection Specification
## Robust Z / MAD + CUSUM

---

# 0. 目标

本规格用于在已有国债期货 Market-State Factors 基础上，构建一个简单、稳定、可解释、可在线运行的事件发现引擎。

核心只使用两类算法：

\[
\boxed{\text{Robust Z / MAD}}
\]

用于发现：

\[
\boxed{\text{Point Event / Shock}}
\]

以及：

\[
\boxed{\text{CUSUM}}
\]

用于发现：

\[
\boxed{\text{Persistent Change / Structural Shift}}
\]

整体逻辑：

\[
Factor_t
\rightarrow
RobustZ_t
\rightarrow
\begin{cases}
|Z_t| \text{ large} & \Rightarrow \text{Point Event}\\
CUSUM(Z_t) \text{ large} & \Rightarrow \text{Persistent Change}
\end{cases}
\]

设计原则：

1. 不直接对原始 L2 字段做 event detection；
2. 事件发现作用在前一层已经构造好的 factors / latent state variables 上；
3. Point Event 与 Persistent Change 分开；
4. 阈值尽量可解释；
5. 第一版参数统一、简单；
6. 后续通过历史 empirical false-alarm / detection-delay 优化；
7. 所有实时判断只能使用当前及过去数据，禁止使用未来信息。

---

# 1. 推荐 Python 实现

## 1.1 Robust Z / MAD

推荐：

```python
pandas
scipy.stats.median_abs_deviation
```

核心接口：

```python
from scipy.stats import median_abs_deviation
```

## 1.2 CUSUM

推荐在线实现：

```python
menelaus
```

推荐离线验证：

```python
detecta
```

第一版生产代码也可以自行实现 CUSUM，因为核心状态更新非常简单。

---

# 2. Event Engine 输入

Event Engine 不建议直接接收全部 432 个 factor。

第一版优先接收少量高解释性 factor / state score。

## 2.1 Liquidity

```text
spread_ticks
min_coverage
size_spread
volume_to_depth
```

## 2.2 Directional Pressure

```text
obi
wobi
capacity_imb
active_flow_imb
```

## 2.3 Fragility

```text
fill_dist_asym
walk_cost_asym
```

## 2.4 Impact

```text
mid_move_ticks
flow_impact_eff
```

实际可先选择每类 2–4 个代表性 factor，而不是所有 space/size/horizon 展开项全部进入 detector。

---

# 3. Sampling Frequency

## 3.1 第一版统一采样

推荐：

\[
\boxed{1s}
\]

即：每 1 秒生成一次用于 event engine 的 factor snapshot。

原因：

- 避免不规则 L2 snapshot arrival 导致 CUSUM 在高活跃时段过快积累；
- 降低计算量；
- 1 秒仍足以捕捉国债期货短期盘口事件；
- 与前面 Market-State Feature 设计兼容。

## 3.2 稳定版辅助采样

可额外保留：

\[
\boxed{3s}
\]

用途：

- 降低微观噪声；
- 验证 1s event 是否有持续性；
- 作为 CUSUM 的辅助输入。

推荐：

```text
Fast detector: 1s
Stable detector: 3s
```

第一版只实现 1s 也可以。

---

# 4. Robust Z / MAD

## 4.1 目的

识别：

> 当前 factor 是否显著偏离近期正常分布。

适合：

- spread spike
- depth collapse
- OBI extreme
- walk-cost spike
- flow burst
- impact spike
- volume/depth pressure spike

---

# 5. Robust Z 公式

对 factor \(x_t\)，在 baseline window \(W\) 内：

\[
Median_t
=
median(x_{t-W:t})
\]

\[
MAD_t
=
median
\left(
|x_i-Median_t|
\right)
\]

Normal-consistent MAD：

\[
Scale_t
=
1.4826 \cdot MAD_t
\]

最终：

\[
\boxed{
Z_t
=
\frac{
x_t-Median_t
}{
Scale_t
}
}
\]

---

# 6. Robust Z 初始参数

第一版：

```yaml
robust_z:
  sampling: 1s
  baseline_window: 5m
  event_threshold: 3.0
  strong_event_threshold: 4.0
  min_obs: 100
  scale_method: MAD
```

## 参数解释

### `baseline_window = 5m`

\[
\boxed{W=5min}
\]

表示：当前值和过去 5 分钟的局部正常状态比较。

优点：

- 足够长，MAD 相对稳定；
- 足够短，可以跟随盘中 liquidity regime；
- 不容易把早盘和午后不同状态混在一起。

### `event_threshold = 3`

\[
|Z_t|\ge3
\]

定义：

```text
Point Event Candidate
```

### `strong_event_threshold = 4`

\[
|Z_t|\ge4
\]

定义：

```text
Strong Point Event
```

注意：金融数据不是 Gaussian，因此 `Z=3` 不应解释为严格的“99.7% confidence”。后续应使用 empirical percentile 校准。

---

# 7. Robust Z Direction

每个 factor 应配置 detection direction。

```yaml
direction:
  upper
  lower
  two_sided
```

建议：

| Factor Type | Direction |
|---|---|
| spread | upper |
| volume_to_depth | upper |
| size_spread | upper |
| min_coverage | lower |
| liquidity depth | lower |
| OBI | two_sided |
| WOBI | two_sided |
| capacity imbalance | two_sided |
| active_flow_imb | two_sided |
| walk_cost_asym | two_sided |
| fill_dist_asym | two_sided |
| mid_move | two_sided |
| flow_impact_eff | upper / two_sided depending definition |

---

# 8. MAD = 0 处理

金融盘口 feature 可能长时间不变，例如：

```text
spread_ticks = 1
```

此时可能：

\[
MAD=0
\]

禁止直接除极小常数制造巨大 Z。

推荐：

```yaml
mad_zero_policy:
  mode: discrete_change
```

规则：

如果：

\[
MAD=0
\]

且：

\[
x_t=Median_t
\]

则：

```text
Z = 0
```

如果：

\[
MAD=0
\]

且：

\[
x_t\neq Median_t
\]

则标记：

```text
discrete_change_event = True
```

并单独给出：

```text
event_strength = absolute_change
```

不要伪造无限大的 Z。

---

# 9. Robust Z 输出

推荐输出：

```text
factor_name
timestamp
value
baseline_median
baseline_mad
robust_z
event_flag
strong_event_flag
event_direction
```

---

# 10. CUSUM

## 10.1 目的

CUSUM 用于发现：

> 当前 factor 是否持续偏离正常，而不是只出现一个极端点。

典型：

- liquidity 持续恶化；
- order flow 持续偏买 / 偏卖；
- walk cost 持续抬升；
- impact efficiency 持续提高；
- spread 进入更宽的新水平。

---

# 11. CUSUM 输入

第一版建议直接使用：

\[
\boxed{RobustZ_t}
\]

而不是 raw factor。

优点：

- 不同 factor 尺度统一；
- \(k,h\) 参数可以跨 factor 共用；
- CUSUM 更容易解释。

---

# 12. CUSUM 公式

正向：

\[
\boxed{
S_t^+
=
\max
\left[
0,
S_{t-1}^+
+
(Z_t-k)
\right]
}
\]

负向：

\[
\boxed{
S_t^-
=
\min
\left[
0,
S_{t-1}^-
+
(Z_t+k)
\right]
}
\]

触发：

\[
S_t^+ \ge h
\]

或：

\[
S_t^- \le -h
\]

---

# 13. CUSUM 初始参数

第一版：

```yaml
cusum:
  input: robust_z
  k: 0.5
  h: 5.0
  reset_threshold: 0.5
  reset_duration: 3s
  sampling: 1s
```

---

# 14. 参数 k 的含义

\[
\boxed{k=0.5}
\]

表示：

> 小于约 0.5 个 robust scale 的持续偏离，不希望明显累积。

例如：

```text
Z:
0.2
0.3
0.1
0.4
```

CUSUM 基本不积累。

但：

```text
Z:
1.0
1.1
1.3
1.0
```

会持续累积。

所以：

\[
k
=
\text{Minimum Persistent Shift of Interest}
\]

---

# 15. 参数 h 的含义

\[
\boxed{h=5}
\]

表示：需要累计足够证据才认为发生 persistent change。

小：

```text
h = 2
```

特点：敏感、false alarm 高。

大：

```text
h = 8
```

特点：更稳定、detection delay 更长。

第一版：

\[
\boxed{h=5}
\]

作为折中。

---

# 16. Reset Logic

不推荐 CUSUM 每次报警立刻 reset。

推荐状态机：

```text
NORMAL
  ↓
CUSUM threshold hit
  ↓
CHANGED
  ↓
|Z| < reset_threshold 持续 reset_duration
  ↓
NORMAL
```

第一版：

\[
reset\_threshold=0.5
\]

\[
reset\_duration=3s
\]

即：Robust Z 回到 ±0.5 以内并持续 3 秒，认为状态恢复。

---

# 17. Event State Machine

建议统一输出 4 种核心状态。

## State 0 — Normal

条件：

```text
|Z| < 3
CUSUM not triggered
```

## State 1 — Point Event

条件：

```text
|Z| >= 3
CUSUM not triggered
```

含义：一次异常 shock，但尚无证据证明发生持续结构变化。

## State 2 — Persistent Change

条件：

```text
CUSUM triggered
|Z| may be moderate
```

含义：单点未必极端，但持续偏离已积累到结构变化水平。

## State 3 — Strong Structural Event

条件：

```text
|Z| >= 3
CUSUM triggered
```

含义：当前异常很强，同时又有持续性证据。

---

# 18. 两个 Detector 的角色分工

| Robust Z | CUSUM | 状态 |
|---|---|---|
| Low | Low | Normal |
| High | Low | Point Shock |
| Low / Medium | High | Gradual / Persistent Shift |
| High | High | Strong Structural Event |

---

# 19. Event Confidence

第一版不要把 Gaussian probability 当 confidence。

推荐 empirical confidence。

对历史 Robust Z：

\[
Confidence_Z
=
F_{empirical}
(
|Z_t|
)
\]

例如，如果 \(|Z_t|\) 高于历史 99.5% 样本：

```text
event_confidence = 0.995
```

CUSUM 可使用历史正常期的最大 CUSUM 分布：

\[
Confidence_C
=
F_{empirical}
(
CUSUM_t
)
\]

第一版如果还没有足够历史校准，可以暂时输出：

```text
event_strength:
  weak
  medium
  strong
```

例如：

```text
|Z| < 3          -> normal
3 <= |Z| < 4     -> event
4 <= |Z| < 6     -> strong
|Z| >= 6         -> extreme
```

---

# 20. 第一版推荐参数总表

## Robust Z

| 参数 | 初始值 | 含义 |
|---|---:|---|
| sampling | 1s | detector 更新频率 |
| baseline_window | 5m | 正常分布估计窗口 |
| event_threshold | 3.0 | point-event threshold |
| strong_threshold | 4.0 | strong event |
| min_obs | 100 | 最少 baseline observation |
| direction | per factor | upper/lower/two-sided |
| scale | MAD | robust dispersion |

## CUSUM

| 参数 | 初始值 | 含义 |
|---|---:|---|
| input | Robust Z | 标准化输入 |
| k | 0.5 | 忽略的小偏移 |
| h | 5.0 | 累积报警阈值 |
| reset_threshold | 0.5 | 恢复正常阈值 |
| reset_duration | 3s | 必须连续恢复时间 |
| sampling | 1s | 更新频率 |

---

# 21. 参数优化原则

后续优化不要以：

```text
accuracy
```

作为唯一目标。

事件发现没有天然完整 label。

优先优化以下三个指标。

---

# 22. Metric 1 — False Alarm Rate

定义：

\[
FAR
=
\frac{
\#FalseEvents
}{
TradingHours
}
\]

建议观察：

```text
events/hour
events/session
events/day
```

例如：

```text
0.5 event/hour
2 events/hour
10 events/hour
```

需要根据系统用途决定容忍度。

---

# 23. Metric 2 — Detection Delay

对已知或人工确认的结构变化：

\[
DetectionDelay
=
T_{alarm}-T_{event}
\]

关注：

```text
median delay
p90 delay
p99 delay
```

如果 `h` 过大，Detection Delay 上升；如果 `h` 过小，False Alarm 上升。

---

# 24. Metric 3 — Event Persistence

定义：

\[
Duration
=
T_{end}-T_{start}
\]

观察事件持续时间分布。

如果绝大多数 event 只有 1 秒，说明 detector 可能过于敏感。

如果绝大多数 >30min，说明可能把 regime 当 event。

---

# 25. 参数优化阶段

## Phase 1 — 固定统一参数

先使用：

```yaml
baseline_window: 5m
z_threshold: 3
strong_z_threshold: 4
cusum_k: 0.5
cusum_h: 5
reset_threshold: 0.5
reset_duration: 3s
```

目的：建立统一 baseline，不先为每个 factor 调参。

---

# 26. Phase 2 — Empirical Threshold Calibration

对每个 factor 计算历史：

```text
Robust Z distribution
CUSUM distribution
events/hour
```

把固定阈值替换成 percentile。

例如：

```text
event threshold = 99.0 percentile
strong event = 99.9 percentile
```

可以保留全市场统一 percentile，但 factor-specific 数值阈值。

---

# 27. Phase 3 — Baseline Window Optimization

测试：

```text
2m
5m
10m
15m
```

比较：

```text
False Alarm
Detection Delay
Event Stability
```

候选：

\[
W\in\{2m,5m,10m,15m\}
\]

---

# 28. Phase 4 — CUSUM Grid Search

推荐很小的 grid：

\[
k\in
\{0.25,0.5,0.75,1.0\}
\]

\[
h\in
\{3,4,5,6,8\}
\]

总共：

\[
4\times5=20
\]

种组合。

每组统计：

```text
events/hour
median detection delay
median duration
p90 duration
```

不要做超大 parameter search。

---

# 29. Phase 5 — Factor-Specific Direction

后续可以对 factor 做单边优化。

例如：

```text
spread_ticks:
    upper only
```

```text
min_coverage:
    lower only
```

```text
walk_cost_asym:
    two sided
```

这样可以显著降低无意义 false alarm。

---

# 30. Phase 6 — Time-of-Day Adjustment

如果发现 09:30 和 13:30 的事件率明显不同，则 baseline 不够。

可以升级成：

\[
Median(X|TimeOfDay)
\]

\[
MAD(X|TimeOfDay)
\]

或者：

```text
rolling local baseline
+
time-of-day normalization
```

建议先使用 rolling 5m，只有确实发现明显 intraday bias 后再增加 TOD 调整。

---

# 31. Phase 7 — Autocorrelation Adjustment

如果某 factor 自相关非常高：

\[
Corr(X_t,X_{t-1})\gg0
\]

CUSUM 可能过度触发。

这时升级为对 innovation 做 CUSUM。

最简单：

\[
\Delta X_t=X_t-X_{t-1}
\]

或者：

\[
X_t=\phi X_{t-1}+\epsilon_t
\]

然后检测：

\[
RobustZ(\epsilon_t)
\]

和：

\[
CUSUM(\epsilon_t)
\]

不要第一版就引入 AR 模型。只有当 empirical false alarm 明显由 persistence 导致时再升级。

---

# 32. Phase 8 — Cross-Factor Event Confirmation

第一版 event 是单 factor detector。

后续可以增加简单确认规则：

```text
event confirmed if >= 2 related factors trigger
within 3 seconds
```

例如：

```text
Ask Fragility Event
```

要求：

```text
walk_cost_asym triggered
AND
capacity_imb triggered
```

或者：

```text
flow_impact_eff triggered
AND
active_flow_imb triggered
```

这比一开始就上复杂 multivariate detector 更可解释。

---

# 33. 建议的优化顺序

严格按以下顺序：

```text
1. 固定参数运行
2. 看 event count
3. 看 false alarm
4. 看 event duration
5. 看 detection delay
6. 调 Z threshold
7. 调 k/h
8. 再调 baseline window
9. 最后才做 factor-specific 参数
```

不要反过来。

---

# 34. Event 输出 Schema

推荐统一输出：

```text
event_id
timestamp_start
timestamp_peak
timestamp_end
symbol
factor_name
feature_family
event_type
direction
robust_z_peak
cusum_peak
strength
confidence
duration_ms
baseline_window
sampling_interval
detector_version
```

---

# 35. event_type

建议固定：

```text
POINT_SHOCK
PERSISTENT_SHIFT
STRONG_STRUCTURAL_EVENT
DISCRETE_CHANGE
```

后续再由 Market-State Layer 映射成：

```text
LIQUIDITY_WITHDRAWAL
ABSORPTION
LIQUIDITY_VACUUM
DIRECTIONAL_PRESSURE
IMPACT_SHIFT
```

注意：Event Detector 不应该直接判断经济含义。

它只回答：

> 哪里发生了异常或变化？

Market-State Interpreter 再回答：

> 这个变化代表什么？

---

# 36. 推荐完整 Pipeline

\[
L2
\rightarrow
Features
\rightarrow
Space/Size/Time Factors
\rightarrow
1s Sampling
\]

然后：

\[
Factor_t
\rightarrow
RobustZ_{5m}
\]

分支一：

\[
|Z|>3
\rightarrow
PointEvent
\]

分支二：

\[
CUSUM(Z;k=0.5,h=5)
\rightarrow
PersistentChange
\]

最后：

\[
PointEvent
+
PersistentChange
\rightarrow
EventState
\]

再进入：

\[
MarketStateInterpretation
\]

---

# 37. 第一版实现建议

第一版不要做：

```text
PCA
Isolation Forest
BOCPD
HMM
Autoencoder
```

先验证：

\[
\boxed{
RobustZ + CUSUM
}
\]

是否已经能够稳定识别：

- point shock；
- gradual shift；
- persistent change；
- structural event。

如果能够做到：

```text
低 false alarm
低 detection delay
事件持续时间合理
经济解释稳定
```

则不需要立刻增加模型复杂度。

---

# 38. 最终推荐初始配置

```yaml
event_engine:
  sampling_interval: 1s

  robust_z:
    baseline_window: 5m
    min_obs: 100
    event_threshold: 3.0
    strong_event_threshold: 4.0
    scale: MAD
    mad_zero_policy: discrete_change

  cusum:
    input: robust_z
    k: 0.5
    h: 5.0
    reset_threshold: 0.5
    reset_duration: 3s

  optimization:
    baseline_window_candidates:
      - 2m
      - 5m
      - 10m
      - 15m

    cusum_k_candidates:
      - 0.25
      - 0.50
      - 0.75
      - 1.00

    cusum_h_candidates:
      - 3
      - 4
      - 5
      - 6
      - 8

    evaluation_metrics:
      - events_per_hour
      - false_alarm_rate
      - median_detection_delay
      - p90_detection_delay
      - median_event_duration
      - p90_event_duration
```

---

# 39. 一句话原则

\[
\boxed{
RobustZ
=
\text{“这个点有多异常？”}
}
\]

\[
\boxed{
CUSUM
=
\text{“这种异常是否已经持续到足以认为状态改变？”}
}
\]

第一版只解决这两个问题。

不要让 Event Detector 同时承担 Market Regime Classification 和 Economic Interpretation。
