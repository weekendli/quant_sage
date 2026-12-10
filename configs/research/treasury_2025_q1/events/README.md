# Q1 2025 event calculation configuration

后续检查、执行与结果使用流程见 [使用指南](USAGE.md)。

持仓周期扩展：[约1小时](holding_1h/README.md)、[多日持仓](holding_multiday/README.md)。新增配置及执行边界见 [持仓周期清单](holding_horizons.manifest.json)。多日策略的日内监控与真正跨日规则明确分开；后者尚未实现。

组合规则细化：[推荐决策与待确认项](COMPOSITE_RULE_DECISIONS.md)、[推荐规则v2](composite_rules.recommended.v2.json)。原proposed草案保留；推荐版明确阈值、确认/结束/恢复及因果关联，仍需组合执行器，尚未冻结或校准。

用户已确认的当前版本：[组合规则v2（冻结、未校准）](composite_rules.v2.uncalibrated.json)，[确认记录与hash](composite_rules.v2.confirmation.json)。holding_1h为主、fast对照，流量关闭、跨日暂不考虑；尚未实现或运行组合执行器。上一段推荐稿作为历史评审版本保留。

组合事件执行器已拆为：[SPEC](../../../../docs/modules/composite_events/SPEC.md)、[IMPLEMENT](../../../../docs/modules/composite_events/IMPLEMENT.md)、[VERIFY](../../../../docs/modules/composite_events/VERIFY.md)。分别规定行为契约、独立subagent实施任务和验收标准；[原文件入口](../../../../docs/modules/composite_events/IMPLEMENTATION_AND_VALIDATION.md)保留导航。

基础事件可先独立接入后台调度，规格见 [Event Run调度接入](../../../../docs/modules/event_run_scheduling/SPEC.md)。此规格不依赖组合执行器实现，当前尚未部署。

本配置覆盖 `treasury_2025_q1_low_redundancy` 的全部 12 个上游 run、16 个真实合约和 16 个目标特征。只准备配置，没有提交事件任务、重算 features 或修改注册表。

## 输入状态

2026-11-12 13:29:46 UTC 通过 ResearchService 只读核对：10 COMPLETE，2 NOT_STARTED。尚未开始的是 `TL_2506_2509` 和 `TS_2506_2509`。全部 12 个 run 均保留在每份 YAML 的 input_run_refs 中，具体 ID、scope 和状态见 manifest.json。输入范围复用 Q1 冻结 split 的连续 session 清单；实际按各 cohort 的合约上市/到期范围读取，不构造连续合约、不合成缺失 session。

**当前不能宣称全部结果可用。** 配置 schema 校验不等于结果覆盖预检。现有加载器可能只消费有链接的结果；因此执行前必须逐 cohort、item、session 核对实际产物齐备及 hash，不可仅凭 missing_dependencies:error 或列出了 12 个 run 就声称覆盖完整。尚未做全量产物/覆盖验证。

## 四组基础检测配置

| 文件 | 内容 | 网格 / 时效 | baseline / min_obs | CUSUM恢复时长 |
|---|---|---|---|---|
| core_1s.yaml | 9 个盘口、报价节奏、价格特征 | 1s / 5s | 5m / 100 | 3s |
| flow_1s.yaml | fast/slow flow、volume pressure；探索组 | 1s / 5s | 5m / 100 | 3s |
| statistics_5s.yaml | price dispersion、depth instability | 5s / 6s | 10m / 60 | 5s |
| structure_30s.yaml | OBI memory、activity structure；慢背景组 | 30s / 35s | 30m / 20 | 30s |

均为 MAD×1.4826、point阈值3/strong阈值4、CUSUM k=0.5/h=5、恢复要求 abs(Z)<0.5。慢组按真实输出步长设置网格，避免同一个输出被每秒重复累积。慢组参数是新的未校准初值；不同网格的 CUSUM 灵敏度不等价，不能直接比较事件频率。5s/30s统计值有重叠的5m业务画像窗口，也不代表独立样本。统计特征还需先完成上游画像窗口，再完成 detector 预热。

所有特征选择 two_sided，以保留压力增加/消退、流动性收缩/恢复、活跃/冷却两个方向。金融含义由组合规则解释：depth/coverage向下、cost/spread向上为压力，反向为改善。OBI/price/flow的原值符号和相对baseline的变化方向分别保存。

flow组保留既有 VOLUME_INCREMENT_UNVERIFIED 等质量警告，仅作探索；不能据此声称已验证逐笔订单流。未知availability按 event_time 假设回放，保留 research_only 标记，derived detected_time为空。阈值与时效均未通过Q1实证校准；本季度未划分训练/留出，不做全样本拟合。

## 七类具名事件与 Step 7

基础 YAML 只执行现有 Robust Z/CUSUM，不会自动输出下列七类具名组合。组合规则草案在 composite_rules.proposed.json；它不是 CLI 支持的执行配置，尚无组合执行器。

| 类型 | 输入与组合 | Step 7 |
|---|---|---|
| 方向性压力突变 | touch/broad OBI；flow作为待核实扩展 | 基础检测不依赖；顺/逆势标签依赖 |
| 流动性收缩 | depth↓、coverage↓、cost↑、spread↑；3s内至少两项 | 不依赖 |
| 价格冲击 | fast price shock/shift；slow move、dispersion作背景 | 趋势加速标签依赖 |
| 压力价格背离代理 | 原值OBI显著偏向一侧、价格未同向移动，持续确认 | 基础不依赖 |
| 可见流动性恢复代理 | 收缩后相对冻结的事前baseline恢复，持续确认 | 不依赖；关联此前收缩 |
| 活跃度变化 | quote interval双向；慢结构/volume作补充 | 不依赖 |
| 跨尺度分歧 | touch/broad OBI异号、fast/slow price异号；幅度和持续过滤 | 数值分歧不依赖；趋势回调标签依赖 |

组合规则以同一实际合约/session/split为单位，缺失中断确认，只读历史与当前有效证据；确认时间不回填。盘口背离不是已证实吸收，盘口恢复不是已证实补单。Step 7 保持并行，后续只关联当时已确认且可用的状态；不使用未来平滑或回填状态，未知趋势保留空值。未命名HMM状态不能直接解释为上涨/下跌。

## 执行边界

YAML已做解析校验，没有运行 detector。manifest.json记录需补齐的前置条件。原Study及split allowed_steps/allowed_stages为3/4/5；本次保留冻结输入及其hash，没有擅自修改授权字段。执行前需单独记录扩展至Step6的执行授权，不能修改旧split造成上游血缘不一致。

现有 `python -m quantsage_discovery.cli detector event --database ... --input ...` 会直接打开Registry；主注册表由现有owner占用，不能直接启动竞争writer。需要先安排兼容单owner的执行路径。本次未停服务、未复制数据库、未执行该命令。

覆盖齐备后建议按cohort及交易日做有界批次，scope取对应请求的有效区间/session，仍保持同一参数；普通文件边界不重置状态。跨scope必须保留合法完整历史回放；episode用稳定ID关联，不能简单相加跨scope承接段。最终执行时冻结实际选中value/audit refs与hash。
