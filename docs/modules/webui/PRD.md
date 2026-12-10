# Research Web UI：需求

子模块：[Scheduler PRD、技术方案与拆分 Specs](scheduler/README.md)（2026-11-13，源码与隔离验收完成，未部署）；沿用当前只读 WebUI，新增全局任务与调度观测入口，不改变本文件历史验收基线。结果见 [Scheduler RESULTS](scheduler/RESULTS.md)，模块总入口见 [README](README.md)。

状态：已实现并完成本地验收（2026-11-08）；本文件是范围基线，细节以 SPEC.md 为准。

## 问题与目标

目前需要通过 CLI/RPC 和运行记录才能了解可用能力、数据、配置和产物。新增只读 Web UI，以精确版本和查询范围连接能力目录、Study、FeatureSet、Run、FeatureResult，让使用者直接判断哪些能算、哪些算过、哪些结果可读且有效。

## 第一版需求

| ID | 用户需求 | 可验收结果 |
|---|---|---|
| R01 | 浏览当前支持的 features | 可搜索/筛选模板和具体定义，二者数量及身份独立 |
| R02 | 浏览统计计算器 | 展示描述统计、catch22、精选 tsfeatures，含版本、单位、限制及后端可用性证据 |
| R03 | 理解 time horizon | L、W、sampling/stride、H 分开展示，显示合法域或已配置值及其来源 |
| R04 | 浏览 datasets | 展示已登记数据源版本、覆盖、合约、质量和时间可用性规则 |
| R05 | 浏览已有 Studies | 全局分页，详情可查看当前及指定 revision、数据源及候选清单 |
| R06 | 浏览 FeatureSets | 全局分页、Study 内筛选、版本/parent、draft/frozen、item/output 映射 |
| R07 | 查看计算记录 | Study/FeatureSet 下按范围筛选 Runs，区分执行状态与研究结论 |
| R08 | 查看 FeatureSet 结果 | 指定 Study/source/scope 后逐项展示覆盖、result refs、健康、质量及实际生产 Run |
| R09 | 检查结果值 | 有限分页读取长表，保留来源、null 和两种时间；不把样本页当全量 |
| R10 | 检查新增集合的结果复用 | 支持 set1/set2 对照及联合长表，重复 result_id 去重，区分生产/消费 Run |
| R11 | 追溯证据 | 从结果定位 Feature、依赖结果、source、split、artifact metadata、Review |
| R12 | 稳定使用 | 筛选深链接、超时/离线/空数据/损坏产物状态清楚，不能静默混用数据源 |

## 范围约定

Dataset 在本版指已登记 DataSource；磁盘中未登记的数据不自动发现、不自动接入。能力目录可以在数据库为空时显示本代码版本已实现的目录，但明确“未登记”。能力声明不等于对任意数据源都可执行。

Time horizon 不是新增独立领域实体。已核对当前 business LOOKBACKS 为 1s、3s、1m、5m、10m、15m、30m、60m；未来须从权威代码投影，不能复制为前端常量。W 与 stride 依实际验证规则及配置展示，不凭示例构造支持列表。H 展示“当前 Step 03–05 未提供未来响应计算”，已有后续规划可链接但不计入支持数。

当前代码目录含 17 个基础描述统计、22 个 catch22 方法、8 个精选 tsfeatures；数量仅是设计核对快照，测试以权威目录比对而非前端硬编码。业务 F07/F08 的窗口聚合目前 pending_semantics，需与可能已 ready 的 snapshot primitive 分别标记。

## 非目标

本版不编辑研究配置、不执行计算、不新增特征公式、不做全量行情浏览/扫描、不生成收益回测或统计结论、不提供完整数据下载、不建立自动宽表合并规则；不建设用户账户系统或远程公开部署。

## 成功标准

验收人员可从 UI 找到一个真实已登记研究、具体集合与所选范围的结果，并追溯 source/split/producer；能演示集合扩展后的复用和缺失情况。空库与缺少 R 后端时页面仍能解释能力状态。全部 R01–R12 有测试或真实验收记录，不用截图替代查询正确性。

实施前可按用户反馈调整展示细节；上述只读范围和技术选择为本次设计决策，未声称用户已逐项确认。
