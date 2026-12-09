# 约 1 小时持仓：事件配置

状态：只新增配置，未执行。输入仍是原Q1冻结FeatureSet `treasury_low_redundancy_v1@2` 和全部12个run。

## 当前可使用的基础检测

| 配置 | 输入 | 网格 / 时效 | baseline / min_obs | CUSUM恢复 |
|---|---|---|---|---|
| [context_10s.yaml](context_10s.yaml) | 5m价格移动、1m宽盘口OBI、即时深度/价差、3s覆盖率/成本、更新间隔 | 10s / 5s | 30m / 60点，约10m历史 | 30s |
| [statistics_30s.yaml](statistics_30s.yaml) | 5m价格位移离散度、5m深度IQR | 30s / 6s | 30m / 20点，约10m历史 | 1m |

两组统一MAD×1.4826、point/strong阈值3/4、CUSUM k=0.5/h=5。全部双向检测，保留压力增加/消退、流动性收缩/恢复的两侧证据。不同网格的CUSUM灵敏度不等价；参数尚未校准。

持仓60m是策略的目标，不是检测器的未来结果标签。10s检测用于持续压力/入场背景和风险；30s统计用于较慢背景。1m宽盘口OBI或5m价格特征不会因baseline变长而成为30m方向。原 [core_1s.yaml](../core_1s.yaml) 可继续单独提供快速价格冲击证据。

## 七类组合事件

[composite_rules.proposed.json](composite_rules.proposed.json) 给出分钟级持续确认建议：方向性压力3m、流动性收缩1m、冲击后持续1m、压力价格背离3m、可见恢复2m、活跃变化2m、跨尺度分歧3m。

这是待实现的组合执行器规则，不直接传给detector CLI。确认窗口不是持仓时间，也不是事后确定事件成功与否。确认时间应保留最后一条判定证据时刻，不能回填到最初候选点。快冲击不必等确认窗口结束才作为风险提示。

## 15／30分钟结构输入

前述 [trend60基线](../../trend60_baseline/README.md) 会生成15/30m价格、15m位移离散度、深度median/IQR等输出。它们属于新的FeatureSet及新run，不能加入本目录原@2配置而沿用旧run引用。

本目录的小时跨尺度规则暂不执行。应等trend60上游完成，再用实际run IDs生成新的event配置；由1m网格/60m baseline等候选参数单独验证其覆盖与预热，不能声称当前YAML已检测完整小时趋势。路径效率、相对深度IQR、区间位置仍缺算子。

## 执行与解释

按 [总使用指南](../USAGE.md) 验证输入及执行身份。现有事件队列接入尚未实现，不能直接向Step3–5队列提交这些YAML。没有启动任务或修改主注册表。

每session独立预热，缺口/stale重置，不跨午休填充。max age不随持仓时间放宽；统计特征本身每5s更新，因此这里仍限制6s。Step7不作为基础事件前置；顺/逆趋势等标签通过后续因果关联生成。

重点检查可判定交易覆盖、episode持续性和删失、零MAD占比、稀疏输入以及连续触发是否被误计为多笔交易。原始OBI/位移符号与相对baseline变化方向分别解释。只作research_only回放，不包含未来60m收益、MFE/MAE或实际交易执行。
