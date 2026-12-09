# Event Run scheduling usage

Status: implementation usage for `event_run_request_v1`. This does not authorize
production migration, owner restart, or a quarterly batch.

## Request contract

`events.validate` and `events.submit` accept one `event_run_request_v1` object.
The request contains exactly one of `event_config` or a hashed `config_ref`,
plus:

- `request_key`: a bounded actor-local idempotency key.
- `created_by`: `{kind: human|agent, id: ...}`.
- `execution_context`: explicit `source_refs`, the exact frozen `split_ref` and
  normalized `scope`, and optional immutable Study revision authorization.
- `runtime_options.score_batch_rows`: a bounded preparation/runtime batch size.

The complete event configuration is resolved and frozen during preparation.
Every selected FeatureResult value/audit artifact is hashed then; the worker
re-verifies those same bytes and never selects a newer result that appears
after submission.

Preparation also requires complete coverage for every configured instrument and
session, the latest FeatureResult health not to be `missing`/`invalid`, the
split manifest to contain explicit `read_ranges`, and every bound DataSource to
authorize research use of that split. Missing or partial coverage returns
`DEPENDENCY_NOT_READY`/`COVERAGE_INSUFFICIENT`; the requested scope is never
silently reduced to the subset that happens to be available.

Logical event IDs remain independent of the publication scope. The Run, stage,
checkpoint, and artifact producer identity includes the exact scope, split
input hashes, and runtime code-compatibility revision. A different scope or
compatible code version therefore creates a different execution identity; it
cannot bind to or reuse the first Run's frozen inputs and outputs.

An executable real-input example is
[`event_run_request.real_smoke.json`](../../steps/06_event_detector/event_run_request.real_smoke.json).
It references the frozen Step06 background smoke config and must only be used
against a Registry containing the declared result.

## Owner RPC and CLI

```bash
python -m quantsage_discovery.cli research owner serve \
  --database /path/to/registry.duckdb \
  --socket /path/to/private-owner/event.sock

python -m quantsage_discovery.cli research events validate \
  --database /path/to/registry.duckdb \
  --socket /path/to/private-owner/event.sock \
  --input request.json

python -m quantsage_discovery.cli research events submit \
  --database /path/to/registry.duckdb \
  --socket /path/to/private-owner/event.sock \
  --input request.json

python -m quantsage_discovery.cli research events execute \
  --database /path/to/registry.duckdb \
  --socket /path/to/private-owner/event.sock \
  RUN_ID

python -m quantsage_discovery.cli research events get \
  --database /path/to/registry.duckdb \
  --socket /path/to/private-owner/event.sock \
  RUN_ID
```

`validate` has no Run/queue/write side effect. `submit` registers only.
`execute` persists queue intent and returns. The shared owner execution pool
claims both feature and Event tasks under its existing total concurrency limit.
Repeating execute/resume for a queued or running Run does not add a worker.
A healthy completed Event Run is hash-verified and reused without a new
dispatch attempt.
`runs.get` verifies completed artifact hashes; corrupt outputs produce an
artifact-health error instead of a false `COMPLETE`. While running, the status
projection reads bounded checkpoint progress and its actual
`last_progress_at`. A stage completed just before a Run finalization crash is
reconciled to `COMPLETE` on the next healthy retry.

Use `runs.list` with `task_kind=event` or CLI:

```bash
python -m quantsage_discovery.cli research events list \
  --database /path/to/registry.duckdb \
  --socket /path/to/private-owner/event.sock \
  --limit 20
```

`runs.list task_kind=event|all` uses offset/limit pagination. Feature-run
filters are rejected explicitly for those typed listings rather than being
accepted and ignored. The legacy default remains `task_kind=feature`.

## Migration and rollback

Opening a v8 Registry applies migration v9:

- `research_dispatch_queue.task_kind` is added with default `feature`; historical
  rows are backfilled before scheduling resumes.
- `detector_run_requests` binds `(task_kind, actor namespace, request_key)` to a
  deterministic Run and request hash.

Take a filesystem/DuckDB backup before any production migration. Rollback is to
stop the owner and restore that pre-v9 backup; older code intentionally rejects
a Registry whose schema version is newer than it supports. Do not manually drop
the new column while an owner is running.

All recovery and kill tests use a temporary Registry and independent owner.
Deployment remains a separate, explicitly authorized operation.
