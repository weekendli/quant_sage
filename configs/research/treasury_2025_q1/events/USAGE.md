# Q1 事件配置后续使用指南

适用 study：`treasury_2025_q1_low_redundancy`。冻结 FeatureSet：`treasury_low_redundancy_v1@2`。

本文说明如何从当前配置推进到基础事件计算、七类组合事件和 Step 7 趋势关联。编写本文时只完成配置准备及解析校验，未执行事件计算、全量产物验证或组合规则计算。

## 1. 文件与使用顺序

所有路径相对仓库根目录 `/data/src/quant_sage`。

| 文件 | 用途 | 建议顺序 |
|---|---|---|
| [manifest.json](manifest.json) | 12 个输入 run、各自 scope、历史状态、执行前置条件 | 首先检查 |
| [core_1s.yaml](core_1s.yaml) | 9 个盘口、报价节奏和价格特征 | 第一批基础事件 |
| [statistics_5s.yaml](statistics_5s.yaml) | 价格离散程度、深度不稳定性 | 第二批基础事件 |
| [structure_30s.yaml](structure_30s.yaml) | OBI memory、activity structure | 慢背景补充 |
| [flow_1s.yaml](flow_1s.yaml) | 主动成交失衡、成交量相对深度压力 | 单列探索结果 |
| [composite_rules.proposed.json](composite_rules.proposed.json) | 七类具名事件的规则草案 | 组合执行器实现后使用 |

四份 YAML 都绑定全部 12 个 run；合起来覆盖 16 个目标特征，各特征只属于一组。10 个依赖项由既有上游结果提供，不单独作为检测目标。

## 2. 先刷新上游状态

`manifest.json` 中的状态是 **2026-11-12 13:29:46 UTC 的快照**：10 COMPLETE，`TL_2506_2509` 和 `TS_2506_2509` 为 NOT_STARTED。它不是实时状态。

在能访问本机 owner socket 的环境执行以下只读检查。使用已安装本项目及其依赖的 Python，不需要安装或启动新服务。

```bash
cd /data/src/quant_sage
python - <<'PY'
import json
from pathlib import Path
from quantsage_discovery.research.rpc import rpc_call

bundle = Path('configs/research/treasury_2025_q1/events')
manifest = json.loads((bundle / 'manifest.json').read_text())
response = rpc_call(
    'artifacts/research/registry.duckdb',
    'runs.list',
    {'study_id': manifest['study_id'], 'limit': 100},
    socket_path='/run/quantsage-research/owner.sock',
)
if not response['ok']:
    raise RuntimeError(response['error'])
current = {run['run_id']: run for run in response['data']['items']}
incomplete = []
for expected in manifest['runs']:
    actual = current.get(expected['run_id'])
    status = actual['status'] if actual else 'MISSING'
    print(expected['label'], expected['run_id'], status)
    if status != 'COMPLETE':
        incomplete.append(expected['label'])
if incomplete:
    raise SystemExit('完整批次输入尚未齐备：' + ', '.join(incomplete))
print('12 个 run 均完成；仍需逐产物、逐分区验证。')
PY
```

如果 owner 不可达，先检查现有服务状态；不要为了查询而启动第二个 Registry writer。上游 run 的补算或启动是独立执行动作，本文的检查不会触发它们。

## 3. 验证输入覆盖与冻结引用

Run COMPLETE 是必要检查，不能替代以下产物检查：

1. 按 `manifest.json` 中每个 cohort 的 scope 和原请求，列出应有的真实合约、交易日、连续 session 和所选 item。到期前、上市后及末日半天安排以原请求为准，不构造“16 合约 × 全季度”的笛卡尔积。
2. 通过现有 ResearchService 的结果/覆盖查询核对实际 FeatureResult。每项必须能唯一解析到冻结的 Feature ref、definition hash 和所需输出。
3. 验证 value/audit 产物存在、hash 正确、单位与 schema 匹配；冻结实际消费的 refs/hashes。检查同 scope 是否有冲突结果。
4. 分开报告缺产物和行级无效。NA、stale、source gap、预热不足不能补零，也不能当作正常状态。

现有检测器会验证消费到的产物，但未开始的 run 可能没有任何结果链接；其他 run 已有同名 feature 时，不能依赖 `missing_dependencies: error` 自动发现所有遗漏分区。**12 个 run 都列入配置，不代表 12 个 run 的结果都已消费。** 完整执行前必须完成上述覆盖比对；覆盖预检自动化尚未随本配置交付。

冻结 split 和 Study 当前仍记录 Step 3/4/5 的执行范围。实际启动 Step 6 前，需要在执行记录中明确本次 Step 6 的范围授权及结果归属，不得直接改写旧 split 或其 hash 来扩大范围。

## 4. 只校验配置，不执行检测

下面的命令检查 YAML、有效配置 hash、12 个输入引用和 16 个目标的唯一覆盖，不打开 Registry、不扫描行情。

```bash
python - <<'PY'
import json
from pathlib import Path
import yaml
from quantsage_discovery.research.detectors.events import (
    resolve_event_config, event_config_hash,
)

bundle = Path('configs/research/treasury_2025_q1/events')
manifest = json.loads((bundle / 'manifest.json').read_text())
expected_runs = {run['run_id'] for run in manifest['runs']}
selected = []
for profile in manifest['profiles']:
    config = resolve_event_config(
        yaml.safe_load((bundle / profile['file']).read_text())
    )
    assert len(config['input_run_refs']) == 12
    assert set(config['input_run_refs']) == expected_runs
    assert event_config_hash(config) == profile['config_hash']
    selected.extend(item['item_id'] for item in config['items'])
    print('PASS', profile['file'])
study = json.loads((bundle.parent / 'study.execution.json').read_text())
assert len(selected) == len(set(selected)) == 16
assert set(selected) == set(study['evaluation_guide']['target_item_ids'])
print('配置校验通过；未执行检测或产物验证。')
PY
```

调整配置后，应保留旧版本，生成新的配置 hash 和执行记录。旧 manifest 中的 hash 校验失败是预期行为，不能忽略后继续声称使用旧冻结配置。

## 5. 先小范围验证，再扩展季度

输入齐备后，建议先选择 `T2506` 的一个完整交易日，执行 core 组，检查预热、重置和 episode 端点。再加入两组统计特征，flow 组单独观察。

制作试跑配置时，另存文件，修改 `scope.instruments/start/end/session_filter`；session_filter 取原请求中该日的交集。不要只缩短 start/end 而保留大量范围外 session。可以保留 12 个输入 run 引用以固定允许使用的结果集合；当前加载器仍可能解析、验证 scope 外的输入，因此缩小发布 scope 不保证输入预检成本同步下降。

完整季度宜按 cohort 和完整交易日生成有界执行配置，逐批保留配置及 hash。普通批次边界不是市场状态边界：盘中截取必须完整回放同一授权 session 的历史，或使用匹配 checkpoint，不能仅补齐 baseline。午休、session、split 和真实缺口按既有规则重置。

分组参数的含义：

| 组 | 网格 | baseline / 最少历史网格点 | 说明 |
|---|---|---|---|
| core、flow | 1s | 5m / 100 | 快速事件；合格历史不足时不可判定 |
| statistics | 5s | 10m / 60 | 约需 5 分钟有效检测历史，另加上游画像预热 |
| structure | 30s | 30m / 20 | 约需 10 分钟有效检测历史，另加上游画像预热 |

实际预热受缺失和重置影响，可能更长。慢组参数未校准；相同 CUSUM k/h 在不同网格下不代表相同检测灵敏度。所有组按双向检测保留变化证据，收缩/恢复等含义在后续规则中判别。

## 6. 基础事件执行接口

当前已实现的 CLI 接口如下。**这是执行模板，只有输入预检、执行范围和单 owner 路径安排好后才使用。** `--input` 应替换为冻结的试跑或批次 YAML。

```bash
python -m quantsage_discovery.cli detector event \
  --database /path/to/execution-registry.duckdb \
  --input configs/research/treasury_2025_q1/events/core_1s.yaml \
  --score-batch-rows 4096
```

`/path/to/execution-registry.duckdb` 是占位符。执行数据库必须包含配置引用的真实 FeatureSet、Runs 和结果链接，空数据库不能使用这些 run IDs。不要把占位符机械替换成主数据库后直接运行：现有 CLI 直接打开 Registry，主数据库正在由 ResearchService owner 管理，当前配置包未提供 owner 内的 detector 调度接口。应先落实兼容单 writer 的执行方案；不要绕过锁，也不要在写入中随意复制 DuckDB/WAL。本文不包含停服务或数据库迁移操作。

`--score-batch-rows` 控制 score 分批处理大小，不是整个季度的总内存上限。应根据试跑实际资源开销确定批次大小。

## 7. 检查并登记产物

每次执行后保存 CLI 返回的 run/stage 身份、产物引用、冻结配置 hash、输入 refs/hashes 和代码版本。检查以下产物：

| 产物 | 主要用途 |
|---|---|
| DetectorManifest | 还原输入、配置、scope、版本和血缘 |
| DetectorScoreTable | 原值、baseline、Z、CUSUM、方向、status 和质量 |
| EventTriggerTable | 单点触发及 CUSUM 入态证据 |
| EventEpisodeTable | 合并后的事件段、承接、自然结束、删失 |
| EventQualityReport | 可判定、预热、无效、事件计数与分布 |
| checkpoint | 按匹配身份恢复计算 |

重点查看各 item 的有效覆盖、预热占比、gap/stale 重置、零 MAD 离散变化、自然完成与删失比例。CUSUM 活动中的每一秒不是新事件；联合状态不额外增加一套事件。跨批次汇总按稳定 episode ID 和 scope 内新开始标记处理，不能重复累计承接段。

比较事件率时，显式核对报告的分母。当前报告也含 scope 墙钟时间相关字段；HFT 日内比较应使用明确的有效交易/可判定覆盖时长，不把跨夜、周末的季度墙钟小时当作有效观察小时。

没有事件也可以是合法结果；不能以必须产生事件作为验收标准。flow 组保留成交量语义警告。所有结果维持 research_only，未知 availability 的 detected_time 保持空值，不能把行情回放时间当成真实可交易时间。

## 8. 从基础产物生成七类具名事件

`composite_rules.proposed.json` 当前是设计稿，不能传给 `detector event --input`。要使用它，需要另外实现并验证组合执行器，消费原值、score、trigger 和 episode，而非只做异常 flag 的 AND。

| 类型 | 识别方式 |
|---|---|
| 方向性压力突变 | touch/broad OBI 的双向变化，原值方向单独保留 |
| 流动性收缩 | 3s 内至少两个不同 item 出现压力方向证据 |
| 价格冲击 | fast price shock/shift；慢价格与离散度提供背景 |
| 压力价格背离代理 | 显著盘口压力与未同向价格移动持续共存 |
| 可见流动性恢复代理 | 关联先前收缩，使用冻结的事前 baseline 确认恢复 |
| 活跃度变化 | quote interval 加快/减慢，慢结构及可靠量字段补充 |
| 跨尺度分歧 | 原值方向与最低幅度条件持续满足 |

规则中的数值和持续窗口是待验证初值。实现前需冻结规则版本、确认/结束/重置方式以及成员引用；验证无信号、缺失、方向反转、scope 承接和未来数据不变性。只有真实执行并通过这些检查后，才能报告已经识别七类组合事件。

## 9. 与 Step 7 关联

Step 6 与 Step 7 并行。基础事件和上述局部组合事件不等待趋势状态；后续关联层才增加顺势冲击、逆势冲击、趋势回调等标签。

关联键至少包含实际合约、session、split 和判定时刻。取当时已经确认且可用的最近状态，并保留状态版本与身份；没有合格状态时标签为空。不使用未来平滑概率或后来回填的状态。未解释的 HMM 状态编号不直接等于上涨/下跌/震荡。未知 availability 下只能作带标记的假设回放关联。

例如：先发布负向价格冲击；若当时 Step 7 已确认上涨，可标为逆势冲击。之后 Step 7 确认下跌转换，应另记转换时间，不能把先前冲击回填为当时已知的趋势反转。

## 10. 完成标准

- 12 个 run 的实际选中分区及 value/audit 产物齐备，refs/hashes 已冻结。
- 四组基础配置按版本执行；覆盖、无效原因和资源使用有真实记录。
- 七类组合规则的实现与执行状态单列，未实现部分明确保留为草案。
- Step 7 标签以当时可用状态关联，未知状态和时间保持空值。
- 参数修改产生新版本，不覆盖旧输入和旧事件；Q1 探索结果不冒充独立留出验证。
