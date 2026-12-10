# Composite Events — Results

Status: **ALGORITHM, DIRECT RUNTIME, TYPED BACKGROUND ROUTING AND REAL SMALL
INTEGRATION VALIDATED**. Production deployment was not performed.

Implementation date: 2026-11-12

## Delivered

- Strict `composite_engine_v1` configuration, authoritative rule/confirmation
  refs, complete resolved defaults, feature/base-detector/Step7 input freezing,
  scope/split authorization, source health and resource budgets.
- Controlled compilation of all seven confirmed rule types; no English-rule
  `eval`, arbitrary expression or threshold duplication.
- Three-valued `TRUE/FALSE/UNAVAILABLE` predicates and a pure state machine for
  both `fast` and `holding_1h`, including exact 4-point/19-grid confirmation,
  direction changes, natural end, invalid censoring, rearm and scope carry-in.
- Liquidity contraction requires capacity and cost evidence groups. Parent
  contributors and candidate-start median/MAD are frozen; recovery uses only
  original contributors and has no epsilon path for zero MAD.
- Sharp point/discrete price impact, CUSUM-only subtype, later persistence
  confirmation, activity faster/slower and independent book/price cross-scale
  subtypes.
- Bounded runtime over real value/audit and base Event score/trigger artifacts,
  including between-grid base evidence, audit gaps, unknown availability,
  deterministic IDs, checkpoints and idempotent publication.
- `CompositeDecisionTable`, `CompositeTriggerTable`, `CompositeEpisodeTable`,
  `CompositeEvidenceTable`, manifest, quality report and checkpoint artifacts
  with explicit Arrow schemas and resolvable member references.
- Optional Step7 as-of annotation uses only already-confirmed and available
  state. Missing state remains null and does not change base composite IDs;
  different annotation inputs change artifact identity.
- Typed `composites.validate/submit/get/list` and shared
  `runs.execute|resume|get|list`; Composite, Event and Feature use the same
  Registry v9 queue, owner, worker pool, capacity and concurrency limit.
- Frozen worker inputs, request-key idempotency, scope-isolated execution
  identity, completion health checks, real checkpoint progress, shared run
  lock, client-exit continuation and owner SIGKILL recovery.

Primary code:

- `quantsage_discovery/research/detectors/composites.py`
- `quantsage_discovery/research/detectors/composite_schemas.py`
- `quantsage_discovery/research/detectors/composite_runtime.py`
- `quantsage_discovery/research/composite_scheduling.py`
- `quantsage_discovery/core/registry.py`
- `quantsage_discovery/research/rpc.py`
- `quantsage_discovery/research/service.py`
- `quantsage_discovery/research_cli.py`
- `tests/test_composite_events.py`
- `tests/test_composite_runtime.py`
- `tests/test_composite_owner_rpc.py`

Usage and background deployment boundaries:
[BACKGROUND_USAGE.md](BACKGROUND_USAGE.md).

## Frozen Rule Identity

- Rules:
  `sha256:c0839d8a151274a17d28c23ffbacb314613ccbf481aa700d74d1cd0f67812db5`
- Confirmation record:
  `sha256:19905ea938cafa61ed3bb2a1496c1a470c570374fa434b9112d72809e29927ec`
- Rule version: `2.0.0-uncalibrated`

The frozen JSON still records historical `executable=false`; it was not changed.
Execution is enabled by the separate resolved `composite_engine_v1` runtime
configuration.

## Verification Matrix

| ID | Result | Evidence |
|---|---|---|
| C01 | PASS | Strict config/unknown-rule/profile/output tests; failure before state-machine execution |
| C02 | PASS | Rule and confirmation byte hash checks |
| C03 | PASS | Missing selected item/session, optional background absence, conflicting-baseline guards |
| C04 | PASS | Constant/no-signal, legal empty output and all-invalid raw-value tests |
| T01 | PASS | Fast 3s = 4 points; holding 3m = 19 grids; one point early does not confirm |
| T02 | PASS | False interruption, direction change, natural end and rearm tests |
| T03 | PASS | Gap/stale/NA and audit unavailability tests; late evidence is unavailable |
| T04 | PASS | Unknown availability propagates and derived availability/detected time stay null |
| T05 | PASS | Chunk continuation, true boundary resets, scope carry-in and short/long scope equivalence |
| R01 | PASS | Buy/sell symmetry, raw imbalance sign and inclusive veto boundaries |
| R02 | PASS | Capacity-only evidence cannot confirm; adding cost evidence does |
| R03 | PASS | Group contribution selection and original-contributor/frozen-baseline recovery |
| R04 | PASS | Base events between Composite grids are replayed; short impact is not lost |
| R05 | PASS | CUSUM-only subtype and discrete-change suspension behavior |
| R06 | PASS | Divergence uses raw signed displacement, including zero, not absence of point flags |
| R07 | PASS | Frozen parent baseline, later rolling-baseline drift, zero-MAD boundary |
| R08 | PASS | Non-contributors cannot substitute; expired/gapped parents do not recover |
| R09 | PASS | Faster/slower symmetry and optional activity context |
| R10 | PASS | Independent book/price subtypes and IDs |
| P01 | PASS | Pre-scope carry-in plus explicit long-scope vs short-scope ID/decision equality |
| P02 | PASS | Fixed-audit future invariance and Step7 late/future-state rejection |
| P03 | PASS | Config/input/audit/checkpoint identity drift creates new identity or is rejected |
| I01 | PASS | Repeated run and different batch sizes produce equivalent logical tables/IDs |
| I02 | PASS | Fragment checkpoint, post-publish pre-DB fault and harmless cached retry |
| Q01 | PASS | Same request-key reuse and same-key/different-content conflict |
| Q02 | PASS | Repeat execute/resume and concurrent producers preserve one task/lock/producer |
| Q03 | PASS | Independent owner completes after the submitting client disconnects |
| Q04 | PASS | Owner SIGKILL after checkpoint resumes the same Composite Run |
| Q05 | PASS | v8 old feature queue migration remains compatible; Feature/Event/Composite route together |
| J01 | PASS | Missing Step7 state is null; late/future state cannot alter past decisions |
| J02 | PASS | Enabling Step7 changes artifact identity but not base decisions/event IDs |
| S01 | PASS | Exact Arrow schema, empty tables, trigger→episode and evidence reference checks |
| S02 | PASS | Bounded streaming; explicit grid-budget exhaustion test never publishes COMPLETE |

## Commands and Results

Composite focused:

```bash
/data/src/research/.venv/bin/python -m pytest -q \
  tests/test_composite_events.py tests/test_composite_runtime.py \
  tests/test_composite_owner_rpc.py
```

Result: **63 passed**. No skips.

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

Result: **191 passed in 74.88s**.

Ruff and `git diff --check` passed across all changed scheduling, detector,
RPC/CLI and test files.

## Real Bounded Integration

Input evidence:
[composite_real_base/evidence.json](../../steps/06_event_detector/composite_real_base/evidence.json).

- FeatureSet: `treasury_low_redundancy_v1@2`
- FeatureSet hash:
  `sha256:aa4c4f121a1f031cb5dbf4ec1cd6c77f365bc702d89ed5b96ee84f03baa51b68`
- Feature Run: `run_bfdc7761e66c46c7aeed22b68c5a5fc0`
- Instrument/session: `T2503`,
  `CN_STOCK:2025-01-02:continuous_morning`
- Scope: `2025-01-02T01:30:00Z`–`03:30:00Z`, exclusive end
- Base Event Runs:
  - core: `run_event_4e285a82e123cbff77b59b6ace478922`
  - statistics: `run_event_46ae8a7a115d1da13e8aec5ee84e7dee`
  - structure: `run_event_722d6661df1e08da4aec578a4b0a645e`
- Direct Composite Run:
  `run_composite_3ee883184006e5fbecf3d36e57f13610`
- Typed owner Run:
  `run_composite_6758ca57c65082666884a577f1d0f429`
- Config hash:
  `sha256:979483159440cb3d6eeda6d74b296a094531b5f0cb6ba7e0897e0cd93fb469e5`
- Base identity:
  `sha256:10de77b2bb25234b5854662274a237f1b90f18e2f63738e106c1febf99bc06ab`
- Typed artifact identity:
  `sha256:adb29374f3d6ccccd453ffa3af6414af00b53b34cca98efed8d6b2171ae2ab27`
- Result: 720 10s grids, 9,305 Decisions, 667 Triggers, 667 Episodes,
  678 Evidence rows
- Typed manifest hash:
  `sha256:213f789ca22daf479f08c4f77a78c3b5fd38f382159171a3546032b59b409a3e`
- Typed artifact hashes:
  - decisions:
    `sha256:8ebbee3be06fee55ce06a514d37a490718b1bfb4b5d15f3e5a709e5c0729a35c`
  - triggers:
    `sha256:e30aa434ab7ee37767a731dd09ccc8db2e82e6753ab138bfb30ad006a3247153`
  - episodes:
    `sha256:65d9d8a653f18be3b9a1f37d2542c09b0001cede2a4a95ec1658a2a6177bf8cd`
  - evidence:
    `sha256:00cb95eea62b8adb29297541ffaa2ea3a0901278b3eba4beba57520be7967dc8`

The typed owner test observed `REGISTERED → QUEUED → RUNNING → COMPLETE` and
dispatch `NOT_QUEUED → QUEUED → RUNNING → DONE`, attempt 1. The submitting
client disconnected after execute; the owner continued and verified every
artifact hash.

The owner was started independently, then the real smoke sequence was:

```bash
/data/src/research/.venv/bin/python -m quantsage_discovery.cli research \
  composites validate --database /tmp/qs-composite-owner-smoke/research.duckdb \
  --socket /tmp/qs-composite-owner-smoke/owner.sock \
  --input docs/modules/composite_events/composite_run_request.real_smoke.json

/data/src/research/.venv/bin/python -m quantsage_discovery.cli research \
  composites submit --database /tmp/qs-composite-owner-smoke/research.duckdb \
  --socket /tmp/qs-composite-owner-smoke/owner.sock \
  --input docs/modules/composite_events/composite_run_request.real_smoke.json

/data/src/research/.venv/bin/python -m quantsage_discovery.cli research \
  composites execute --database /tmp/qs-composite-owner-smoke/research.duckdb \
  --socket /tmp/qs-composite-owner-smoke/owner.sock \
  run_composite_6758ca57c65082666884a577f1d0f429

/data/src/research/.venv/bin/python -m quantsage_discovery.cli research \
  composites get --database /tmp/qs-composite-owner-smoke/research.duckdb \
  --socket /tmp/qs-composite-owner-smoke/owner.sock \
  run_composite_6758ca57c65082666884a577f1d0f429
```

Background evidence:
[background_evidence.json](background_evidence.json).
Typed-owner evidence:
[typed_owner_evidence.json](../../steps/06_event_detector/composite_real_base/typed_owner_evidence.json).

Real integration used a `/tmp` Registry copy and did not modify the main
Registry. All input/audit availability is unknown, so outputs remain
`research_only`, `availability_unverified` and `event_time_assumed_replay`.

## State and Limits

- Seven-rule/two-profile algorithm: complete and synthetic-fixture verified.
- Direct Composite runtime and artifact recovery: complete.
- Shared typed owner/queue routing: complete in isolated owner tests.
- Real T2503 small-scope integration: complete.
- Step7 valid-state path: synthetic serialized tests pass; real Step7 inputs are
  `MODEL_UNAVAILABLE`, so the real run truthfully used annotation disabled/null.
- Production migration, main-owner restart and full-quarter execution:
  **not executed**.
- Full 1.6GB audit-copy owner startup did not reach socket-ready within 180s
  because recovery scanned roughly 37,000 historical stages. The bounded slim
  copy proved the typed route; production startup/performance validation
  remains a deployment prerequisite.
- The event counts are software/lineage evidence only. Thresholds remain
  uncalibrated; no predictive validity, tradability or causal probability is
  claimed.
