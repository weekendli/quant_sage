# Research Web UI：技术方案

Scheduler 子模块的增量技术方案见 [scheduler/TECHNICAL_PLAN.md](scheduler/TECHNICAL_PLAN.md)，接口和文件落点沿用本模块架构；源码与隔离验收已完成，证据见 [scheduler/RESULTS.md](scheduler/RESULTS.md)，生产服务未升级。以下基础模块历史说明保持不变。

## 实现现状与缺口

以下核对于 2026-11-08，以工作区代码为准；部分旧总览文档仍包含历史状态，不能据此认定接口未实现。

| 能力 | 当前实现 | 本模块工作 |
|---|---|---|
| 精确对象读取 | sources.get、studies.get、feature_sets.get、features.get、runs.get | 复用 |
| 具体 Feature 分页 | features.list → list_feature_page | 复用 |
| 结果列表/数值/覆盖/比较 | results.list/read、studies.coverage、runs.compare | 复用并投影 |
| Reviews | reviews.list | 复用 |
| 全局发现 | 部分 repository/registry 内部读取存在；RPC 缺少 source/study/set/run 等完整列表 | 增加有界只读列表 |
| 能力目录 | l2_primitives、business_windows、statistical_windows/backends 的文档工厂及参数域 | 增加无注册副作用的目录投影 |
| Web | pyproject 当前无 Web 运行依赖 | 新增独立可选 webui extra 和启动入口 |

## 技术决策

选择 Python FastAPI + Jinja2 页面 + 本地 CSS/原生 JavaScript；可选依赖包含 FastAPI、Uvicorn、Jinja2，具体兼容版本在实施时解析并记录。理由是同仓 Python、需要稳定 HTTP 查询契约和可复制 URL，第一版页面主要为目录/表格，不需要单独 Node 构建链。浏览器不加载 CDN 脚本。替代方案：Streamlit 初始搭建快，但本方案优先显式路由与 HTTP 行为；React SPA 在本版没有足以抵消第二套构建链的交互需求。

设计阶段未安装依赖；实施时已在项目隔离 venv 核对并验证 FastAPI 0.136.3、
Starlette 0.52.1、Jinja2 3.1.6、HTTPX 0.28.1 和 Uvicorn 0.54.0。

```mermaid
flowchart LR
  B[浏览器] --> W[webui HTTP / 模板 / 展示投影]
  W --> C[ResearchReader seam]
  C --> R[同用户 Unix socket RPC]
  R --> S[现有 ResearchService / 只读目录查询]
  S --> D[单 owner 管理的 DuckDB]
  S --> P[已发布 Parquet 与 manifests]
```

webui module 隐藏目录合并、血缘装配和分页复杂性。测试以 HTTP interface 为主要入口，ResearchReader 是注入 RPC adapter / fixture adapter 的 seam。禁止在 Web 进程打开目标 DuckDB（包括 read_only），或从请求参数读取任意本地文件。复用 owner 串行数据库访问约束，HTTP 阻塞 RPC 调用放在线程执行，不阻塞异步事件循环。

## 模块布局（实施目标）

```text
src/module/webui/
  app.py                # app factory、路由、错误映射、启动配置
  reader.py             # 有限只读 interface 与 RPC adapter
  projections.py        # 页面 DTO、item/output/result、能力对照
  templates/            # 页面与公共布局
  static/               # 本地 CSS/JS
quantsage_discovery/research/
  discovery.py          # 新增：owner 内分页发现与 capability projection
tests/test_webui_*.py
```

实现包名为 `module.webui`，通过 setuptools 的 `src` 包发现安装；该目录优先于
旧草案中的 `quantsage_discovery/webui`，不维护第二份 Web UI。

不预建 Step 06–12。改动 research/service.py、rpc.py 仅增加本 spec 的只读查询；需要时在 repository/catalog/registry 内新增有界 SQL，禁止 Web 层持有 SQL。优先用既有表及 feature_set_outputs 映射，不新增结果表、不迁移 FeatureResult schema。模板/static 必须作为 wheel package data 打包。

## 能力投影与时间目录

内置目录来源：primitive_template_documents/snapshot_catalog_entries、business_template_documents/business_catalog_entries、statistical_template_document/metric_documents、statistical_backends 版本与参数声明。不得启动时调用 register_* 来“补齐”数据库。

目录按 ref + definition identity 与数据库注册版本对照；同 ref 内容不同应报告 mismatch，不能覆盖冻结目录。还需展示数据库中非内置注册项，并标注来源。后端状态为 unknown/available/unavailable，包含 checked_at/reason；基本页面加载只读取证据，显式环境检查才运行有超时的 import/Rscript 版本探测，不执行统计计算。缺少后端不隐藏目录方法。

Horizon rows 包含 role、value/domain、origin ref、constraint、support status。L/W/采样来自模板验证器或具体 Feature/FeatureSet；如果验证规则不便 introspect，在同一 research module 导出公共约束描述，由验证与目录共用；不允许另写一套前端合法性规则。

## 查询成本和一致性

持久化实体列表在 SQL 内筛选/排序/分页，禁止读取全部记录再分页；固定大小的内置能力目录可在 owner 内投影后分页，但不得据此全量读取用户登记目录。默认 limit=50，最大 100；数值预览默认 100、最大 500 行、最多 100 个 result refs，遵守现有 RPC 上限。Web 不循环拉取所有页去计算总数。基础列表不递归验证文件；结果页明确显示未校验状态，用户主动校验/预览时调用既有验证逻辑。

现有 studies.coverage 可能遍历广范围数据，不能在每个列表行自动调用。仅在用户选定范围后执行；执行前从日历/已登记 coverage 元数据估算合约×交易日×session，超过 500 个分区拒绝并请求缩小范围；无法估算时要求选择单合约单交易日单 session。owner 侧同样执行上限与工作预算，达到时返回明确错误/截断信息，不只在 HTTP 外层超时。复用既有 20s 查询预算，HTTP deadline 30s，不无限重试或扫描历史。

页面响应包含 queried_at、引用版本和范围；不声称跨多个 RPC 的全局事务快照。Study 最新 revision 改变时提示刷新。immutable 详情可短缓存；默认首版不缓存动态结果/coverage，禁止把“曾健康”当作“现在已验证”。

## 结果投影

1. 读取 frozen FeatureSet resolved_items，展开 item/output → feature_ref/definition_hash；draft 只展示配置，不提供冻结结果覆盖结论。
2. 指定 Study/revision/source/scope 调用 studies.coverage(feature_set_ref=...)；显式传入所展示 item_ids，避免默认 backlog 语义漏项。保留每个 source/split 及诊断字段。
3. results.list 支持按 run_id/study_id/feature_ref/source_ref/split_id 等筛选，但当前不接受 feature_set_ref；不得直接传入该字段。全局 set 详情需选关联 Study；未关联 Study 时只浏览定义。
4. consumer Run 由 run_result_links 查得，producer 来自 FeatureResult；新增有界 lineage 查询供详情使用。跨 Study 的物理缓存结果标明其生产来源，仅列出当前 Study 的消费关系。
5. 多集合联合先对 result_id 去重，调用 results.read。保留来源和 split metadata，不宣称 HTTP 长表是可回测矩阵。不同来源/split 可并列预览，但有明确分组，不作互换。

只读是研究配置及数值不可变：results.read 和 verify=true 的现有健康验证可能追加 health records。UI 标注“校验会记录健康检查”，测试应允许这类既有审计写入；不得把 GET 触发配置/执行写操作。

## 运行与交付

目标命令 `quantsage-webui --database /absolute/research.duckdb --socket /absolute/owner.sock --host 127.0.0.1 --port 8765`。socket 可省略时复用现有派生规则；database 必填且不能由浏览器改变。默认 localhost，已有 owner 独立启动，UI 不管理其生命周期。用户后续授权 LAN 发布：Brighton nginx 在 `192.168.1.102:8765` 做 `192.168.1.0/24` ACL 与 Host 限制，backend 仍只监听 `127.0.0.1:8766`；部署记录见 ops/services.md。

HTTP 提供固定只读 allowlist，不提供任意 RPC/SQL 转发或文件路径下载。使用参数校验、模板转义、同源资源和 Host 检查；环境检查使用固定命令，不拼接浏览器输入。owner 断开返回 503，超时 504，未知对象 404，非法筛选 422；错误带 request_id，不泄露栈信息。
