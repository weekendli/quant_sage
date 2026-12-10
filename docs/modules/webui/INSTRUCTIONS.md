# QuantSage Web UI：Agent 执行指令

请实现 QuantSage Research Web UI，严格按照已有设计、需求和 spec，交付可运行、经过验证的完整版本。

- 工作目录：`/data/src/quant_sage`
- Web UI 代码目录：`/data/src/quant_sage/src/module/webui`
- 本任务明确授权使用 subagents，实现 W01–W04 并完成验证，不只提出计划。

## 一、先阅读约束与设计

开始任何修改前，读取：

- `/home/jianl/ops/AGENTS.md`
- 仓库 `AGENTS.md`，以及相关目录中的 `AGENTS.md`
- [共同契约](../../COMMON_CONTRACTS.md)
- [架构](../../ARCHITECTURE.md)
- [页面设计](DESIGN.md)
- [需求 PRD](PRD.md)
- [技术方案](TECHNICAL_PLAN.md)
- [执行 Spec](SPEC.md)
- [分步实施说明](IMPLEMENT.md)
- [验收清单](VERIFY.md)

检查 `git status`，保留已有未提交改动，不覆盖、清理或回退其他工作。

## 二、目录要求与冲突处理

用户指定的 `src/module/webui` 优先于技术方案中建议的 `quantsage_discovery/webui` 路径。

Web UI 的应用入口、reader、展示投影、模板、CSS、JavaScript 均放在：

```text
src/module/webui/
```

合理配置 Python 包发现、包名和命令行入口，确保可编辑安装及 wheel 安装后均能运行。不要依赖从仓库根目录启动、临时修改 `sys.path` 或外部 `PYTHONPATH`。

研究查询扩展仍放在现有 `quantsage_discovery/research` 等对应模块；测试放在 `tests`；实施记录放在 `docs/modules/webui`。同步修正文档中的目标路径，避免维护两个 Web UI 实现。

## 三、交付目标

交付实际可用的只读 Web UI，覆盖：

1. **Features**：公式模板与已登记具体 Feature 分开展示。
2. **Statistical calculators**：描述统计、catch22、精选 tsfeatures，展示版本、参数、输入条件、单位与后端状态。
3. **Time horizons**：区分业务 L、统计 W、sampling/stride、未来响应 H；从权威定义获取合法域，不在前端维护重复常量。
4. **Datasets**：已登记 DataSource 的精确版本、覆盖及质量/时间规则。
5. **Studies**：列表、详情、revision、候选清单、关联配置和运行。
6. **FeatureSets**：版本、draft/frozen、parent、items/outputs。
7. **Results**：指定 Study/source/scope 后展示覆盖、质量、健康、数值预览、依赖和实际生产/消费 Run。
8. **集合对照**：两个 FeatureSet 的共同/新增/移除定义对照与联合长表预览。

实现范围和具体行为以 PRD、SPEC、VERIFY 为准。不要把静态展示或 mock 页面当作真实数据集成交付。

## 四、技术与数据约束

采用技术方案中的 FastAPI + Jinja2 + 本地 CSS/原生 JavaScript。Web UI 通过同用户 owner RPC 访问现有研究能力。

必须满足：

- Web 进程不得直接连接目标 DuckDB，包括 `read_only`。
- 不提供任意 RPC、SQL、文件路径转发或下载入口。
- 不自动登记目录、创建研究、冻结集合或执行计算。
- 不因浏览页面而扫描完整原始行情。
- 列表、预览、coverage 均有分页、范围、超时和工作预算。
- 不按名称合并不同定义、数据源或 split。
- 相同 `result_id` 的联合预览去重，保留来源信息。
- 不自动填值、执行 as-of join 或生成回测宽表。
- 不混淆 `event_time` 与 `available_time`。
- 已处理覆盖、文件健康、数值有效性分别展示。
- 缺失信息保留 unknown/null，不伪造 ready 或成功状态。
- 允许既有显式健康校验追加健康审计，但不能修改研究配置、执行记录或数值文件。
- 默认仅 loopback 运行，不部署 nginx/systemd。

## 五、Subagents 分工与实施顺序

主 agent 负责接口契约、集成、验证和最终交付。

先完成 **W01**：由一个 subagent 负责 owner 内只读发现查询、能力目录、环境状态、分页、历史和血缘，以及对应测试。`service/rpc/registry` 的修改由单一负责人完成。

W01 验收通过并固定 interface 后，可并行分配：

- **Subagent A**：Web 应用、RPC reader、目录页面、打包与启动入口。
- **Subagent B**：研究工作台、结果展示、集合对照及预览。
- **Subagent C**：独立测试与 spec 核查，报告缺陷和验收缺口。

根据可用并发额度调度，不要求同时启动全部 agent。并行前明确文件归属，避免多个 agent 同时编辑同一文件。需要修改共享文件时，由主 agent 协调或统一合入。

按 IMPLEMENT.md 的 **W01 → W02 → W03 → W04** 推进。每个增量均交付可运行行为与验证证据，不预建无行为的空壳。主 agent 不得只转发 subagent 的成功报告，必须独立运行关键检查。

## 六、验证要求

完成 VERIFY.md 全部适用项目，至少包括以下验证。

### 1. 自动测试

- 空库、未登记能力、自定义登记项、pending 和后端不可用。
- 超过一页的数据、筛选、非法 cursor、无效范围和未知字段。
- `set1={A,B}`、`set2={A,B,C}` 的缓存复用与 producer/consumer。
- set2 仅包含新增 C 时的单集合和联合展示。
- partial coverage、不同 source/split、重复 result refs、null、零行及文件缺失。
- 单 owner RPC、资源预算、超时和错误映射。

### 2. 浏览器验证

使用可用的 `agent-browser` skill，实际启动 UI 并浏览主要流程。检查深链接、分页、筛选、加载/空白/错误状态、时区、迟到请求和前端控制台错误，保存关键截图。

### 3. 真实数据验证

使用已有登记的研究和产物，选择有限范围验证完整浏览链路。不启动新计算来制造验收数据。缺少可用对象时记录具体缺失，完成其余验证，不以 fixture 验收冒充真实验收。

### 4. 打包验证

在临时环境验证构建及 wheel 安装；确认入口、模板和静态资源均可用。

### 5. 回归

运行相关既有 owner RPC、research queries 测试，以及本模块测试和项目规定的静态检查。记录实际命令与结果；已有失败需明确归因，不隐藏或跳过冒充通过。

发现缺陷后修复并重跑相关验证，直到满足验收条件；只有确实缺少外部条件时才记录阻断。

## 七、完成记录与最终交付

更新：

- `docs/modules/webui/RESULTS.md`
- 文档中的实际目录与启动说明
- `docs/IMPLEMENTATION_STATUS.md`
- `docs/STEP_IMPLEMENTATION_TRACKER.md`
- 按 ops 要求追加操作日志

不要把尚未通过的增量或研究算法阶段标记 COMPLETE。

最终报告提供：

- 实现范围和代码位置。
- 可复制的安装、owner 连接和 Web UI 启动命令。
- 测试及打包验证结果。
- 浏览器截图位置。
- 真实验收使用的 refs、范围及观察结果。
- 未通过项、阻断和实际限制。

交付标准是用户按说明能启动并使用 Web UI，而不是仅生成代码。不要提交、推送或对外部署，除非另有明确授权。
