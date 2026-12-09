# 组合事件执行器 — VERIFY

状态：**待编写并运行的验收标准，未声称任何测试已通过**。行为依据为[SPEC.md](SPEC.md)，实施步骤见[IMPLEMENT.md](IMPLEMENT.md)。保留原验收编号，便于代码、测试和结果报告逐项追踪。

## 1. 验证矩阵

以下均是**需编写并运行的验收测试**，不是已通过声明。以序列化value/audit/score/trigger及冻结manifest作为输入fixture，不能只用未追踪的内存mock证明算法正确。

| 编号 | 场景 | 必须断言 |
|---|---|---|
| C01 | 非法/未知/重复规则、profile、输出 | 执行前失败，不写伪完成Run |
| C02 | 规则文件hash与确认记录不符 | 拒绝，无阈值静默覆盖 |
| C03 | 缺选中item/session、冲突baseline | 报具体分区；未选缺项不阻塞 |
| C04 | 合法空输入、全部无效、常量/无信号 | schema合法空事件及准确质量原因 |
| T01 | 1s/3s和10s/3m确认端点 | 分别4/19个连续合法点，提前一格不触发 |
| T02 | 条件中断、反向、自然结束、重新武装 | 计时、ID和结束原因逐点正确，无额外cooldown |
| T03 | gap/stale/NA、迟到value/audit | 三值处理，不把缺失当false；已知迟到不提前生效 |
| T04 | unknown availability及baseline依赖 | 标记传播，派生时间null，原时间不改写 |
| T05 | 普通chunk、session、split、scope | 普通chunk连续，真实边界reset；scope只裁发布 |
| R01 | 压力正负与相对baseline符号不同 | 原值方向与异常方向分开、veto边界包含等号 |
| R02 | depth+coverage均异常、成本正常 | 不满足两组确认；加入cost或spread才可确认 |
| R03 | 两组贡献item在确认中替换 | 按已冻结组策略判断，父贡献/事前baseline正确 |
| R04 | 降采样前发生短冲击 | 不丢base起始，只发一次组合，时间不回填 |
| R05 | CUSUM-only与discrete暂停 | 子类型、active/suspended证据不混用 |
| R06 | 原始价格为0、反向、无shock但仍上涨 | 背离依raw value，不依“没事件” |
| R07 | 恢复baseline随压力漂移、零MAD | 仍用首候选冻结参照，无epsilon假恢复 |
| R08 | 非原贡献项恢复、父过期、gap | 不凑票；expired不记成功；关联不跨边界 |
| R09 | 活跃方向及慢背景缺失 | 快慢对称；optional缺失仅注释unknown |
| R10 | book与price分歧同现/方向改变 | 子类型独立ID，不伪称30m分歧或趋势反转 |
| P01 | scope从候选中段或活动段开始 | 完整历史/checkpoint结果与长scope重叠完全一致 |
| P02 | 更新未来value/未来Step7，固定audit | 过去决定、时间、ID完全不变 |
| P03 | 修改audit快照/配置/输入版本 | 新身份，旧结果不覆盖，错误checkpoint拒绝 |
| I01 | 同配置重复运行与不同chunk | 逻辑结果/ID一致，producer不增加 |
| I02 | publish前后、DB commit前后、checkpoint前后崩溃 | 恢复无重复trigger/episode/成员，引用完整 |
| Q01 | 相同request_key重复/不同内容 | 同Run复用/明确冲突 |
| Q02 | 并发重复execute/resume、已有RUNNING | 一个任务/执行锁，不创建第二个计算者 |
| Q03 | 客户端提交后退出 | 独立owner继续推进并发布 |
| Q04 | 独立owner被kill后重启 | typed dispatch和checkpoint恢复，不重放已提交结果 |
| Q05 | 旧schema迁移及原feature任务 | 默认kind兼容，老接口/状态/缓存不回归 |
| J01 | Step7缺失、迟到、模型换版、编号重排 | null/合法映射；不影响基础事件或用未来状态 |
| J02 | 启用/禁用注释 | 基础ID/决定一致；产物身份随注释输入变化 |
| S01 | 表类型/nullability/主外键、空表、删失 | Schema验证及所有成员引用可解析 |
| S02 | 长序列与低资源预算 | 记录峰值资源；有界内存或明确超限失败，不静默丢数据 |

数值predicate用手工序列断言，非只断言“产生了一条事件”。故障测试使用独立进程/临时目录，socket/systemd相关检查不要触碰主owner。门槛不得为获得非空事件而修改。

## 2. 真实输入最小集成

选一个已有结果完整的真实合约、单个合法session和小scope，先检查必需Step6结果是否已存在。仅基础FeatureSet完成不等于有基础detector结果。

- 优先消费已有结果；缺基础Step6时如需小范围生成，应单独列出命令、授权scope与产物，仍不重算全季度或改原feature公式。
- 集成不要求七类都发生；可选明确rule子集，但七类完整功能须由合成fixture覆盖。记录selected/unselected依赖。
- 保存实际Feature/value/audit/detector refs与hash、scope、profile、规则hash、pre-scope回放边界、score/decision覆盖、trigger/episode/删失数、资源及不可用原因。
- 条件允许时用独立owner将该组合Run入队，客户端退出后确认仍有推进；无需等待Codex维持进程。完成后复验manifest/payload hash和幂等重试。
- 真实结果可能全空或unknown；诚实报告，不编造吸收、趋势或预测收益。没有检测标签时FAR、detection delay和概率confidence不可估。

若现有真实输入缺少合法所选产物，完成其余实现与synthetic验证，精确报告阻碍；不能伪造Run ID、input hash或真实集成成功，也不能把整体标为全部完成。

## 3. 验证命令与完成报告

建议新增 `tests/test_composite_events.py`、`test_composite_runtime.py`、`test_composite_owner_rpc.py`；实际文件名可调整。至少运行：

```bash
python -m pytest -q tests/test_composite_events.py tests/test_composite_runtime.py
python -m pytest -q tests/test_composite_owner_rpc.py tests/test_research_owner_rpc.py
python -m pytest -q tests/test_event_detector.py tests/test_regime_detector.py \
  tests/test_research_execution.py tests/test_registry_duckdb.py
```

新增文件尚不存在，上述是未来需执行的命令。按实际变更运行Ruff与git diff --check；CLI/RPC validate、submit、execute、status命令由实现确定后写入结果报告，不能先伪称当前已支持。必要socket权限按工具规范处理，不用服务重启绕过。

交付：代码、schema、序列化fixture、测试、可执行小配置、迁移/兼容说明、使用文档和 `docs/modules/composite_events/RESULTS.md`。报告精确命令/测试结果/跳过项/真实refs/资源/限制。更新实现状态时单列组合扩展，不把原Step06基础检测完成状态覆盖掉。满足全部实际适用验收后才标完成；算法、队列、真实集成可分别报告状态。


## 4. 完成检查表

- [ ] SPEC中的配置、输入、规则、时钟、表schema和错误映射均有真实实现。
- [ ] 上述验收矩阵逐项关联实际测试名、命令、结果或明确未完成原因；不把占位断言计为通过。
- [ ] 七规则和两个profile有序列化fixture及逐点数值/时间/ID断言。
- [ ] 幂等、chunk/scope/checkpoint及崩溃恢复验证通过。
- [ ] 共享typed dispatch扩展composite，与既有feature/event兼容，独立owner证明不依赖客户端。
- [ ] Step7可选注释有因果与身份测试，缺失不改变基础事件。
- [ ] 完成可用真实小scope集成及产物hash验证，或明确报告真实集成未完成，禁止整体伪报完成。
- [ ] RESULTS记录算法/后台/真实集成/部署的独立状态、精确命令、refs、资源、跳过和限制。
- [ ] Ruff、git diff --check及受影响模块回归完成；未改已确认阈值或冻结输入身份。
- [ ] 原Step06完成历史、主服务、正在运行的任务及无关工作保持完整。

队列Q类测试同时覆盖[Event Run调度SPEC](../event_run_scheduling/SPEC.md)的共享契约；不要将共享基础已通过当作组合路由自动通过。部署不是算法验收前置，也不能将独立测试完成写成生产已部署。
