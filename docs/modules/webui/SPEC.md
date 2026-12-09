# Research Web UI：执行 Spec v1

Scheduler 子模块的接口契约和 S01–S04 实施拆分见 [scheduler/SPEC.md](scheduler/SPEC.md)（已实现并完成隔离验收，未部署，证据见 [RESULTS](scheduler/RESULTS.md)）。以下内容保留为基础模块规格。

规范词 MUST/不得 为验收要求。范围及页面见 PRD.md、DESIGN.md；技术方案见 TECHNICAL_PLAN.md。所有新增接口为实施目标，不能作为已存在接口调用。

## 1. 新增 owner RPC interface

保持 research_rpc_v1 envelope 和既有方法行为。下表方法加入 service + owner allowlist；名称固定，不提供通用 SQL。

| method | params（除明确必填均可选） | 返回 |
|---|---|---|
| catalog.capabilities.list | category=template/metric/provider/horizon、kind、q、status、origin、limit、cursor | capability page |
| catalog.environment.get | probe=false；true 时进行有界环境探测 | backend status + checked_at/reason/version |
| sources.list | q、source_id、limit、cursor | DataSource summary page，保留各版本 |
| studies.list | q、status、source_ref、limit、cursor | 当前 revision summary page |
| studies.history | study_id 必填、limit、cursor | revision page |
| feature_sets.list | q、study_id、feature_set_id、status、limit、cursor | version summary page |
| runs.list | study_id、feature_set_ref、status、source_ref、instrument_id、start/end、limit、cursor | research Run summary page |
| results.lineage | result_id 必填、study_id 必填、limit、cursor | producer + 当前 Study 内 consumer link page |

capability 以 ref 为稳定身份；horizon 行使用 role + origin_ref + canonical value/domain hash 身份。category=metric 的 family 为 descriptive/catch22/tsfeatures/other；模板分 primitive/business/statistical。字段缺失为 null/unknown，不猜值。能力返回 implementation_status、registration_status、backend_status，三者不合并为一个 ready。环境检查最多 5s；超时状态 unknown，说明原因。

统一分页 envelope：`{schema_version, items, next_cursor, truncated, queried_at}`。schema_version 为实体专用 `<entity>_page_v1`。默认 50、最大 100。排序按实体 ID + 版本/revision + 稳定 tie-breaker；cursor 为签名绑定规范化筛选和排序的 opaque token，不能用于其他筛选。非法 cursor/未知字段报 INVALID_CONFIG。相同数据快照分页不得重复或漏项；并发变更为 best effort，响应保留 revision/queried_at，刷新从首页开始。q 为大小写不敏感的 ID/name 子串，最长 128 字符；SQL 参数绑定并正确转义 LIKE 元字符。

sources summary：source_ref/hash、名称（无名称用 ref）、format、instruments、coverage bounds、availability_mode、质量限制摘要。Study summary：study_id/name/objective/status/revision/source_refs/feature_set_refs。FeatureSet summary：ref/name/status/parent_ref/item_count/resolved_output_count/config_hash；draft 的 output count 未解析时 null。Run summary：run_id/study_id/study_revision/feature_set_ref/status/source_refs/scope/created_at，数量仅来自 ledger；不把 COMPLETE 当成功假设。

runs.list 的时间过滤为半开区间相交，start/end 必须成对且带时区；source/instrument 筛选匹配冻结 request。只包含 research Runs。results.lineage 保留 producer 的真实 Study 来源，consumer 列表仅返回指定 Study 的 links，不复制产物。

## 2. HTTP interface

页面路由：`/`、`/features`、`/calculators`、`/horizons`、`/datasets`、`/studies`、`/feature-sets`、`/studies/{study_id}`、`/feature-sets/{ref}`、`/runs/{run_id}`、`/results/{result_id}`。所有版本引用按 URI path segment 编码/解码一次。详情 links 能返回来源筛选。

JSON 查询路径统一 `/api/v1/`：

| HTTP | 路径 | 行为 |
|---|---|---|
| GET | capabilities、datasets、studies、feature-sets、runs | 对应 owner 有界列表 |
| GET | features | 现有 features.list |
| GET | datasets/{ref}、studies/{id}、feature-sets/{ref}、features/{ref}、runs/{id} | 既有 getter；Study 支持 revision |
| GET | studies/{id}/history、studies/{id}/reviews | 有界历史/Reviews |
| GET | environment | 已知环境状态，不触发 probe |
| POST | environment/check | 固定、有限环境探测；不得注册 provider |
| POST | coverage/query | 必填 study_id/source_refs/scope/feature_set_ref；revision 可选；item_ids 可选，省略为 frozen set 的全部 items；verify 默认 false |
| POST | feature-set-comparison/query | 必填 study_id/left_ref/right_ref/source_refs/scope；revision 可选，verify 默认 false；输出定义差集与双方 coverage，遵守预算 |
| POST | results/query | 现有 results.list 参数；verify 默认 false，绑定固定 database |
| POST | results/preview | 现有 results.read 参数 result_refs/columns/scope/limit/cursor；强制健康验证 |
| GET | results/{id}/lineage | 必填 study_id，分页 consumer links |

HTTP POST 用于结构化只读查询与显式校验，不代表开放执行。禁止 `/rpc` 万能路由；所有 HTTP 对任意未知字段/方法明确拒绝。HTTP envelope 为 `{data, meta:{request_id, queried_at}}`，其中 data 保留 owner 分页 envelope；错误为 `{error:{code,message,retryable},meta:{request_id}}`，不嵌入 traceback。

预览页默认 100 行，上限 500，最多 100 个唯一 refs；客户端去重不能绕过服务器 ref 数上限。超限查询返回 422，保留提示；不自动取前 N 个后冒充全部。结果 meta 加入每个 ref 的 split/source/scope/health 信息，已有行字段不删除。

## 3. 展示与计算不变量

1. 全局支持目录 ≠ 登记 Feature ≠ 已有数值结果；每项显示证据来源。
2. set + source + scope + Study revision 为结果视图上下文；不设 FeatureSet.executed 字段。
3. item/output 到结果采用 feature_ref/definition_hash 映射，保留 alias；不同版本/定义不按名称合并。
4. quality 的 n_total/n_valid、health、processed coverage 分开展示；n_total=0 的有效比例为 null，不显示 100%。未处理区间/源缺口/文件失效分开。
5. `verify=false` 的数值及健康信息都标注未校验；“历史最后健康”附 checked_at，不变成当前保证。超时不变成空结果。
6. 结果长表保留 result_id、feature_ref、definition_hash、source_ref、producer_run_id 与六个可读数据字段；split 从 result metadata 显示。跨集合同一 result_id 只取一次，不对不同 result_id 自动去重或择新。
7. 区间统一 `[start,end)`，event_time 不替代 available_time，未知 availability 保持 null/research_only。图不跨 session/null/source gap 连线。
8. 页面只消费已登记 metadata/有限结果，不打开原始行情；artifact URI 可作文本展示，不提供任意路径 HTTP 访问。
9. draft 集合可以浏览 items，未解析 outputs 显示未冻结，不调用覆盖推断其计算身份。
10. 已登记 H 规划与未实现 calculator 均不能计入当前支持/可执行数。

## 4. 示例行为

fixture：source S、split P、scope D；set1={A,B}；set2={A,B,C}；Run1 生产 rA/rB；Run2 消费 rA/rB 并生产 rC。

- set2 Results：A/B/C 三项，A/B producer Run1、consumer Run2；联合预览 refs 为 rA/rB/rC。
- 改 set2={C}：set2 页只有 C；对照页显示左独有 A/B、右独有 C；联合预览仍三项。
- C 仅覆盖 D 的一半：明确 partial，未覆盖区间可见；A/B 不因 C 未完成改成 failed。
- 源变为 S2 或 split 变为 P2：单独分组，不能用 S/P 的结果补成 S2/P2 已覆盖。
- rA 文件丢失：普通列表可显示未验证；显式预览返回损坏/缺失错误，不能显示旧缓存数值或零。

## 5. 资源及错误

新增列表 100 项上限；metadata SQL 内分页；coverage 上限 500 分区且 owner 内有 20s deadline/工作预算；环境探测 5s，RPC/HTTP 请求最长 30s。超过预算用明确 error code，不阻塞 owner 无限运行。队列/繁忙错误允许用户重试，不自动无限轮询。

已存在的 RPC 错误码优先复用；新增 `QUERY_SCOPE_TOO_LARGE`、`QUERY_BUDGET_EXCEEDED` 必须有测试和 HTTP 映射。后台未知错误返回 500 并在本地记录 request_id，页面不暴露完整内部路径/栈。
