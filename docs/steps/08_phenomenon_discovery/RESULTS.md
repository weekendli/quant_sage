# Step 08 Phenomenon Discovery — Results

Status: **COMPLETE FOR ARTIFACT CORE, SHARED TYPED SCHEDULING AND BOUNDED REAL
INTEGRATION**. Production deployment is not included.

Implementation date: 2026-11-13

## Delivered

- Strict versioned `phenomenon_discovery_v1` config with explicit hashed
  Feature/Event/Regime artifacts, scope, split, detectors, deduplication,
  research-only availability policy and resource budgets.
- Input hash/manifest verification and whitelist-only Parquet reads. Future
  label columns are ignored by the loader and cannot change a Card's semantic
  identity.
- `tail_anomaly`, `divergence`, `conditional_contrast` and
  `residual_structure` detectors.
- Stable phenomenon IDs, matched temporal controls, counterexamples,
  open questions, quality flags, support-based scoring and explicit
  `observed_unverified` status.
- Overlapping detector windows are merged while preserving detector identities.
  Repeated same-clock patterns across at least three days become one seasonal
  background Card with `SEASONAL_BACKGROUND_SUSPECTED`.
- Schema-complete `phenomenon_registry_v1`,
  `phenomenon_evidence_table_v1`, `phenomenon_quality_report_v1` and
  `phenomenon_manifest_v1` artifacts using the shared `ArtifactStore` atomic
  publication path.
- Crash-before-manifest rollback, idempotent completed-bundle reuse and a
  command-line entrypoint are implemented.
- Strict `phenomenon_run_request_v1` preparation, request-key idempotency,
  source/split/Study authorization and frozen input identity.
- `phenomena.validate/submit/get/list`, shared `runs.execute/resume/get/list`,
  typed `task_kind=phenomenon`, worker routing and CLI integration. Submit only
  registers; execute/queue remains explicit.
- Completed artifacts are hash-verified before reuse. Input drift, corrupt
  completed output, failed-resume and stage/run finalization windows are
  covered. The owner completes queued work after the client disconnects.

Primary code:

- `quantsage_discovery/research/phenomena.py`
- `quantsage_discovery/research/phenomenon_schemas.py`
- `quantsage_discovery/research/phenomenon_scheduling.py`
- `tests/test_phenomenon_discovery.py`
- `tests/test_phenomenon_owner_rpc.py`
- [USAGE.md](USAGE.md)
- [real_integration.json](real_integration.json)

## Acceptance Verification

| Check | Result | Evidence |
|---|---|---|
| Injected depth depletion with unchanged price yields a Card | PASS | `test_injected_depth_depletion_and_flat_price_yields_card` |
| Pure repeated seasonal pattern is not counted as independent discoveries | PASS | `test_repeated_clock_pattern_is_one_seasonal_background_candidate` |
| Duplicate overlapping windows are merged and preserve detector identity | PASS | `test_duplicate_overlapping_detectors_are_merged` |
| Negative controls are emitted | PASS | Trigger/control assertions and real evidence table |
| Future labels cannot alter Card semantics | PASS | `test_future_label_columns_do_not_change_card_semantics` |
| No-signal input yields an empty registry with a reason | PASS | `test_white_noise_yields_empty_registry_with_reason` |
| Tail, residual and conditional-contrast detectors are real | PASS | `test_tail_residual_and_conditional_detectors_are_real` |
| Strict config and tampered input rejection | PASS | `test_strict_config_and_tampered_input_are_rejected` |
| Arrow/JSON schemas, cache reuse and crash rollback | PASS | `test_bundle_is_schema_valid_idempotent_and_cached`; `test_bundle_fault_before_manifest_leaves_no_complete_bundle` |
| Shared typed queue and owner routing | PASS | `test_validate_submit_queue_and_execute_phenomenon`; `test_owner_rpc_executes_phenomenon_after_client_disconnect` |
| Input drift, idempotency and corrupt output | PASS | `test_request_key_conflict_and_scope_identity`; `test_input_drift_and_corrupt_output_are_rejected` |
| Crash recovery without duplicate publication | PASS | `test_fault_recovery_reuses_published_bundle_once` |

Commands:

```bash
/data/src/research/.venv/bin/python -m pytest -q \
  tests/test_phenomenon_discovery.py tests/test_phenomenon_owner_rpc.py

/data/src/research/.venv/bin/ruff check \
  quantsage_discovery/research/phenomena.py \
  quantsage_discovery/research/phenomenon_schemas.py \
  tests/test_phenomenon_discovery.py

git diff --check
```

Results: **15 passed**; Ruff and `git diff --check` passed.

Final Event/Composite/Step08/startup/owner regression:

```bash
/data/src/research/.venv/bin/python -m pytest -q \
  tests/test_phenomenon_discovery.py tests/test_phenomenon_owner_rpc.py \
  tests/test_composite_events.py tests/test_composite_runtime.py \
  tests/test_composite_owner_rpc.py tests/test_event_run_scheduling.py \
  tests/test_research_startup_recovery.py tests/test_research_owner_rpc.py \
  tests/test_research_execution.py tests/test_registry_duckdb.py
```

Result: **147 passed in 59.98s**, no failures or skips.

The typed background test starts an independent owner, runs
`phenomena.validate → submit → runs.execute → runs.get`, closes the client
connection after execute, observes `RUNNING → COMPLETE` and
`QUEUED → RUNNING → DONE`, then verifies the `phenomenon` listing route.

## Real Bounded Integration

Real command:

```bash
/data/src/research/.venv/bin/python \
  -m quantsage_discovery.research.phenomena \
  --config docs/steps/08_phenomenon_discovery/real_integration.json \
  --artifacts-root /tmp/quantsage-step08-final3-9bbVnR
```

- Instrument/session: `T2503`,
  `CN_STOCK:2025-01-02:continuous_morning`
- Scope: `2025-01-02T01:30:00Z`–`03:30:00Z`
- Inputs: real `depth_level_now` and `price_move_fast` Feature artifacts from
  `run_bfdc7761e66c46c7aeed22b68c5a5fc0`
- Facts scanned: 21,204
- Candidates: 1
- Run/stage:
  `run_phenomenon_9db3631694dbead6577cb9b45fa07365` /
  `stage_phenomenon_9db3631694dbead6577cb9b45fa07365`
- Code revision: `phenomenon_discovery_v1+source:0c7138e1aff2e962`
- Config hash:
  `sha256:f870c66702ec9e726686edc50fa4820a4a4c62d3e91263d24d797e31f18bd05e`
- Registry identity:
  `sha256:a2012fd2d736efc58913b78f4f33cdc5a6746b45e2437da1da59f0be9d1eb5df`
- Card: `P-4875b080da17`, divergence, `observed_unverified`
- Card window: `03:29:54.400Z`–`03:29:59.400Z`
- Evidence: 23 rows, including 3 matched controls
- Wall time: 0.75 s; maximum RSS: 185,880 KiB
- Input/output hashes and all final manifests were verified

Detailed refs and hashes:
[real_integration_evidence.json](real_integration_evidence.json).

## Limits and Remaining Integration

- The configured depth threshold of 500 is an explicit uncalibrated smoke-test
  threshold, not a fitted or validated parameter.
- The real feature artifacts have no historical availability timestamps. The
  result correctly remains `research_only`, `availability_unverified` and
  `event_time_assumed_replay`.
- One Card does not establish price absorption, causality or predictive value.
- Event and Regime artifact loading is covered by a dedicated serialized
  fixture; the bounded real run exercised Feature artifacts only.
- Motif and nonlinear recurrence are intentionally deferred.
- Production migration/deployment and broad multi-session discovery are not
  performed.
