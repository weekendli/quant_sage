# Event Run Scheduling — Results

Status: **IMPLEMENTED AND ISOLATED-VALIDATED**. Production migration, main-owner
restart and quarterly execution were intentionally not performed.

Implementation date: 2026-11-12

## Delivered

- Strict `event_run_request_v1` parsing with `event_config` or hashed
  `config_ref`, actor-local request keys, explicit execution authorization and
  bounded runtime options.
- A side-effect-free `events.validate` and a separate `events.submit`. Submit
  registers one deterministic Run and frozen input bundle but does not create a
  numeric stage or enqueue work.
- Complete preflight of every configured instrument/session/time range, frozen
  split `read_ranges`, source/Study authorization, selected FeatureResult
  value/audit bytes and latest health. Partial coverage is rejected rather than
  silently intersected with available data.
- Logical event IDs remain publication-scope independent. Run, stage,
  checkpoint and producer identity include the exact scope, input hashes and
  compatible source revision, so different publication scopes cannot reuse the
  wrong Run.
- Versioned Registry migration v9 adds
  `research_dispatch_queue.task_kind` (old rows default to `feature`) and an
  atomic detector request-key binding table. Historical migrations/checksums
  are unchanged.
- Feature, Event and later Composite tasks share the existing owner,
  `research_dispatch_queue`, worker pool, queue capacity and total execution
  concurrency. Route selection comes from the persisted Run/task kind.
- Worker execution re-verifies the frozen value/audit bundle and cannot select
  newer results. Direct and queued entrypoints share a per-Run execution lock.
- Completed artifacts are hash-verified before reuse. Corrupt output is
  rejected with `ARTIFACT_INVALID`; input deletion/hash drift fails explicitly.
  A stage completed just before Run finalization is reconciled on retry.
- Owner recovery distinguishes RUNNING dispatch intent from mere registration.
  A registered-but-never-executed Event Run remains registered after restart.
- Running status is backed by bounded checkpoint progress and actual
  `last_progress_at`; queue `DONE` requires successful runtime finalization.
- RPC/CLI coverage:
  - `events.validate|submit|execute|resume|get|list`
  - shared `runs.execute|resume|get|list`
  - `runs.list task_kind=feature|event|composite|all`
  - bounded per-kind `owner.status`
- Operator usage, migration and rollback notes:
  [USAGE.md](USAGE.md).

Primary code:

- `quantsage_discovery/research/event_scheduling.py`
- `quantsage_discovery/core/registry.py`
- `quantsage_discovery/research/rpc.py`
- `quantsage_discovery/research/service.py`
- `quantsage_discovery/research/detectors/common.py`
- `quantsage_discovery/research/detectors/runtime.py`
- `quantsage_discovery/research_cli.py`
- `tests/test_event_run_scheduling.py`

## Acceptance Matrix

| ID | Result | Evidence |
|---|---|---|
| V01 | PASS | Strict detector/request config tests; invalid schemas fail before a Run, stage or dispatch is written |
| V02 | PASS | `test_validate_and_submit_are_distinct_and_idempotent` |
| V03 | PASS | Missing instrument/session/partial range tests; health checks distinguish `DEPENDENCY_NOT_READY` and preserve `unverified` |
| V04 | PASS | Complete parent Run is not accepted as proof of selected partition coverage |
| V05 | PASS | Frozen payload remains the queued input after later upstream publication |
| V06 | PASS | Payload deletion/hash drift fails without selecting a replacement |
| I01 | PASS | Same key/same request reuse and same key/different request conflict |
| I02 | PASS | Same logical identity, different keys and repeated execute/resume reuse one Run/queue entry |
| I03 | PASS | `test_concurrent_executors_share_one_identity_and_producer` |
| I04 | PASS | Healthy completion reuses; corrupt artifacts are rejected |
| Q01 | PASS | Feature/Event share one typed queue and preserve total execution concurrency |
| Q02 | PASS | Unknown/mismatched task kinds and unsubmitted Event Runs are rejected |
| Q03 | PASS | Independent owner continues after the submitting client exits |
| Q04 | PASS | Registered-only Run does not execute after owner restart |
| Q05 | PASS | Owner SIGKILL after checkpoint resumes the same Run/attempt identity |
| Q06 | PASS | A non-success executor result marks dispatch failed, not done |
| R01 | PASS | Stage-success/Run-finalization reconciliation and publication recovery tests |
| R02 | PASS | Compatibility revision and checkpoint/input identity changes are rejected or create a new execution identity |
| R03 | PASS | Batch/chunk changes preserve logical outputs; real direct baseline uses the same event algorithm |
| S01 | PASS | Validation, queue, running, complete, failed, reused and corrupt status projections |
| S02 | PASS | Offset/limit typed listing and bounded checkpoint progress; unsupported filters are rejected |
| M01 | PASS | Synthetic v8 queue rows migrate to v9 with `task_kind=feature` |
| M02 | PASS | Existing direct Event Runs remain readable; incompatible execution context requires a new Run |
| A01 | PASS | Serialized synthetic FeatureResult/audit/score/trigger/episode tests, including no-signal and invalid rows |
| A02 | PASS | Real bounded T2603 Event Run with verified input/output hashes |

## Commands and Results

Final shared regression, run outside the sandbox because the tests create
independent Unix sockets:

```bash
/data/src/research/.venv/bin/python -m pytest -q \
  tests/test_composite_owner_rpc.py tests/test_composite_runtime.py \
  tests/test_composite_events.py tests/test_event_run_scheduling.py \
  tests/test_event_detector.py tests/test_regime_detector.py \
  tests/test_research_owner_rpc.py tests/test_research_execution.py \
  tests/test_registry_duckdb.py tests/test_run_planner.py \
  tests/test_research_queries.py
```

Result: **191 passed in 74.88s**, no failures or skips. The final count includes
the added Composite all-invalid, resource-budget and short-scope/long-scope
regressions.

```bash
/data/src/research/.venv/bin/ruff check \
  quantsage_discovery/core/registry.py \
  quantsage_discovery/research/event_scheduling.py \
  quantsage_discovery/research/composite_scheduling.py \
  quantsage_discovery/research/rpc.py \
  quantsage_discovery/research/service.py \
  quantsage_discovery/research/detectors \
  quantsage_discovery/research_cli.py \
  tests/test_event_run_scheduling.py \
  tests/test_composite_events.py \
  tests/test_composite_runtime.py \
  tests/test_composite_owner_rpc.py tests/detector_fixtures.py

git diff --check
```

Both checks passed.

### Owner Startup Recovery Optimization

The owner no longer reconstructs every historical research Run before binding
its socket. Startup now:

1. reconciles only Runs with `RUNNING`/`IN_PROGRESS` state or an interrupted
   `RUNNING` stage;
2. binds the private socket and starts serving;
3. reconstructs historical Run receipts one durable page at a time;
4. scans unregistered receipt directories in bounded pages after that.

`owner.status` exposes the recovery phase, candidate count, runs recovered,
files scanned/quarantined, background completion and errors.

Full v8-copy benchmark:

- input: 33 Runs, 37,338 Stages, 35,339 FeatureResults,
  37,076 research receipts (446,461,375 bytes)
- previous startup: not socket-ready within 180 seconds
- optimized startup: **socket-ready in 11.102 seconds**, including the 9.46
  second v8→v9 migration
- after five seconds, the socket remained responsive while background recovery
  had reconstructed 3 Runs
- stopping the owner persisted a cursor at 4/33 Runs; the full background pass
  was intentionally not completed in this benchmark

Evidence:
[STARTUP_RECOVERY_EVIDENCE.json](STARTUP_RECOVERY_EVIDENCE.json).

## Real Bounded Integration

Temporary Registry only:
`/tmp/quantsage-event-run-real-8TVOSj/research.duckdb`.

- Instrument/session: `T2603`,
  `CN_STOCK:2026-01-05:continuous_morning`
- Scope: `2026-01-05T01:30:00Z`–`01:40:00Z`, exclusive end
- FeatureSet: `real_abc_candidates@1`
- Upstream Run: `run_979612f3321f4f7da50f0eb4aedcb9c6`
- Result: `result_53604bb678f50fb2e292d705821bfe2d`
- Value hash:
  `sha256:b4e0f14bd9592f79600485fc6c48b5cc1a84cb66befdd9c6b9f0ce7a6b756330`
- Audit hash:
  `sha256:405872cb554b850bd2ec4c587000d7fc54c82254fd6216bc47c73694218b481f`
- Run/stage:
  `run_event_5b36169d1db244f9b3c1a3fa86c3fa56`
  /
  `stage_event_5b36169d1db244f9b3c1a3fa86c3fa56`
- Logical identity:
  `sha256:ba6bad4e03dfac8cfc38f7fe91728c5d5514b9e5b4675e7c66b24a10dced06e9`
- Execution identity:
  `sha256:493d75095eec8344bc80bde47f6dda9f2734d9363aa2151942a0ca876ef91caf`
- Output: 600 scores, 21 triggers, 8 episodes
- Score hash:
  `sha256:f96449d75540133403b9b600197be5286a18a303eca467fe0242bbe8dc738fe7`
- Trigger hash:
  `sha256:237641ca03615b92c771a47fa969e01cc99a2bcec56c776c128c2434e8bc32b0`
- Episode hash:
  `sha256:4a3a22343ade83b2c1ee98fe244997518b0c58648674b799e6bc41552f0149eb`
- Wall time: 0.78s; maximum RSS: 288,748 KiB

The real dataset has no historical availability timestamps. Outputs therefore
remain `research_only`, `availability_unverified`,
`event_time_assumed_replay`, with derived availability/detected time null.

The bounded direct execution command was:

```bash
/data/src/research/.venv/bin/python -m quantsage_discovery.cli detector event \
  --database /tmp/quantsage-event-run-real-8TVOSj/research.duckdb \
  --input docs/steps/06_event_detector/event_run_background_smoke.yaml \
  --score-batch-rows 1024
```

## State and Limits

- Algorithm/direct runtime: complete.
- Typed owner/background scheduler: complete in independent temporary
  Registries and independent owners.
- Real bounded integration: complete for one T2603 session.
- Production migration/deployment: **not executed**.
- Full-quarter batch execution: **not executed**.
- The real event smoke used the direct executor; owner/queue behavior is proven
  by independent socket/SIGKILL tests and the Composite background integration.
- Marking an Event Run complete does not claim threshold calibration,
  predictive power or tradability.
