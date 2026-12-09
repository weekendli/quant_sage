# Q1 趋势基线的 mid 涨跌幅观测

新配置为同一 60 分钟趋势 study 提供一个独立实验。新的 FeatureSet 为
`treasury_trend60_pct_return_v2@1`，从原来的 22 项定义扩展为 24 项。
Q1 主 study 的本地修订稿也选入同样两项，见
[主 study 配置](../../study.pct_returns.json)和[主 FeatureSet](../../feature_set.pct_returns.json)。

| 字段 | 计算 | 用途 |
|---|---|---|
| `mid_return_pct_15m` | `100 × (mid 当前价 − mid 历史价) / mid 历史价`，历史点距当前约 15 分钟 | 与 30 分钟涨跌幅对照 |
| `mid_return_pct_30m` | 同公式，窗口改为 30 分钟 | HMM 的第 8 个观测输入 |

单位是百分比数值，例如 `0.0952` 表示上涨 `0.0952%`。历史端点在同一连续
交易时段内向后匹配，最大允许陈旧 5 秒。历史不足、已知缺口、陈旧端点和非法价格
显式返回空值，审计记录匹配时间。结果通过现有研究回放语义传递。

30 分钟涨跌幅使用观测级 `normalization: identity`，直接把有符号百分比交给 HMM。
这一维跳过 rolling median/MAD 和裁剪，仍遵守网格、可用时间、时效与缺口检查。
其余七维沿用各自的基线定义和现有标准化。实验仍是三状态模型。新增维度与原
30 分钟 tick 位移来自相同价格端点，建议用相同合约和日期对照原模型，以检查
趋势状态与确认延迟是否改善。

从仓库根目录执行。默认使用独立目录
`artifacts/research/trend60_pct_return_v2`。

```bash
PYTHONPATH=. python scripts/run_trend60_baseline.py \
  --config configs/research/treasury_2025_q1/trend60_baseline/pct_return_v2/pipeline.yaml \
  --action all --instrument T2506
```

真实数据验证限于 T2506 在 2025-01-02 上午的两个涨跌幅与其 mid 依赖。
对应 Run 为 `run_89cc407100d74f2e8e240ae955e81cb2`，隔离注册表中记录为
`COMPLETE`。T2506 季度计划有 2,736 个就绪单元，阻塞为 0。季度趋势 HMM 尚未运行。
