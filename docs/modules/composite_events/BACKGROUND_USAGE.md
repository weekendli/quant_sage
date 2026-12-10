# Composite Run 后台调度使用说明

Composite Run 与 Feature/Event Run 共用同一 ResearchService owner、持久化
`research_dispatch_queue` 和 worker 总数限制。`composites.submit` 只注册并冻结
输入，不会执行；必须再调用 `runs.execute`。

## 请求

可执行示例：

- `docs/steps/06_event_detector/composite_real_base/composite_holding_1h.yaml`
- `docs/modules/composite_events/composite_run_request.real_smoke.json`

请求格式为 `composite_run_request_v1`。`composite_config` 与 `config_ref`
必须二选一；使用 `config_ref` 时，YAML/JSON 的实际 SHA-256 必须与
`content_hash` 一致。submit 时冻结：

- 完整解析配置及规则/确认记录 hash；
- 每个 FeatureResult 的 value/audit refs、hash、quality 和最新健康状态；
- 每个基础 Event Run 的 manifest/score/trigger/episode refs 与 hash；
- 可选 Step7 状态输入及 as-of 限制；
- split/scope、authorization context、资源预算和代码兼容 revision。

不同 publication scope 产生不同 Run 身份；逻辑组合事件 ID 不包含发布
scope。worker 只恢复冻结输入，不能改选排队期间出现的新结果。

## CLI

```bash
python -m quantsage_discovery.cli research composites validate \
  --database /path/research.duckdb \
  --socket /path/owner.sock \
  --input request.json

python -m quantsage_discovery.cli research composites submit \
  --database /path/research.duckdb \
  --socket /path/owner.sock \
  --input request.json

python -m quantsage_discovery.cli research composites execute \
  --database /path/research.duckdb \
  --socket /path/owner.sock \
  run_composite_...

python -m quantsage_discovery.cli research composites get \
  --database /path/research.duckdb \
  --socket /path/owner.sock \
  run_composite_...

python -m quantsage_discovery.cli research composites list \
  --database /path/research.duckdb \
  --socket /path/owner.sock \
  --limit 20
```

`runs.execute` 和 `runs.resume` 对 composite 使用同一个入口。已健康完成且
artifact hash 全部复验通过的 Run 返回复用结果，不重新入队。损坏产物返回
`ARTIFACT_INVALID`；输入漂移返回依赖错误，不会替换为最新输入。

## 状态

`runs.get`/`composites.get` 同时给出 Run、Stage 与 dispatch 状态。运行中可从
checkpoint 读取 `grids_processed`、`groups_complete`、`fragment_count` 和
`last_progress_at`。队列状态 `DONE` 只在执行器成功返回并完成 dispatch
finalization 后出现，因此可能短暂观察到 Stage `SUCCEEDED` 而 dispatch 仍为
`RUNNING`。

## 迁移与部署

本扩展使用现有 v9 `task_kind` 迁移，没有新增表、队列或并发池。部署前应：

1. 在独立 Registry 副本验证 v8→v9 和旧 feature 队列；
2. 停止或协调主 owner，确认不打断正在运行的任务；
3. 备份 Registry DB/WAL 与必要 artifacts；
4. 迁移后检查 `task_kind`、dispatch kind 计数和旧 Feature Run 可读性；
5. 回滚时恢复 DB/WAL 备份并回到 v8 代码；v9 新增字段/表不用于旧版本。

本轮交付没有迁移生产库、重启主 owner 或执行季度批处理。
