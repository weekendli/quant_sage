# Step 10 Discovery Cube — Results

Status: **INDEPENDENT ARTIFACT CORE COMPLETE; SHARED REGISTRY/OWNER SCHEDULING
NOT YET CONNECTED**.

Implementation date: 2026-11-13

## Delivered

- Strict `discovery_cube_v1` configuration with hashed Hypothesis Registry,
  frozen split, discovery scope, Feature/Condition Registry refs, clock-time
  horizons, bounded bootstrap/search budgets and explicit `plan_only` versus
  `discovery_evaluate` modes.
- Deterministic Feature × Condition × Horizon candidate generation from
  proposed Hypothesis Cards. Candidate identity includes the hypothesis,
  Feature ref, Condition ref, horizon, outcome and seed.
- Complete trial ledger: accepted cells, per-hypothesis/global budget
  rejections and duplicates remain queryable. Search-family size is recorded
  for every result.
- Strict future-label construction:
  - decision time is the latest available Feature/participating state time;
  - clock horizons use `decision_time + H`;
  - default backward-as-of valuation cannot cross max-age or sessions;
  - optional `at_or_after` records `horizon_age_ms` and execution delay;
  - targets reaching the discovery-scope end are censored.
- Discovery-only evaluation with condition-false nearest same-session controls,
  unconditioned comparison, day-block bootstrap confidence intervals,
  independent-trading-day de-overlapping, coverage and explicit insufficient
  sample/status reasons.
- No holdout participation in candidate generation. `PROMISING_FOR_VALIDATION`
  is a screening status, not a confirmed finding.
- Schema-complete:
  - `cube_registry_v1`
  - `cube_cell_table_v1`
  - `cube_trial_table_v1`
  - `cube_result_table_v1`
  - `cube_evidence_table_v1`
  - `cube_quality_report_v1`
  - `cube_manifest_v1`
- Atomic artifact publication, cache reuse and crash-before-manifest rollback.
- Bounded Parquet iteration, input hash verification and explicit row-budget
  failure.

Primary code:

- `quantsage_discovery/research/discovery_cube.py`
- `quantsage_discovery/research/discovery_cube_schemas.py`
- `tests/test_discovery_cube.py`
- [USAGE.md](USAGE.md)
- [real_integration.json](real_integration.json)

## Verification

Command:

```bash
/data/src/research/.venv/bin/python -m pytest -q tests/test_discovery_cube.py
```

Result: **12 passed**.

Coverage:

- decision-time and exact 1m horizon boundaries;
- delayed availability and stale/as-of behavior;
- explicit `at_or_after` delay;
- discovery-scope censoring;
- condition-false matched control and day-block interval;
- insufficient/empty coverage without fake significance;
- unique cells across horizon variants;
- full trial ledger and deterministic budget truncation;
- holdout rewrite invariance for candidate selection;
- serialized Parquet/Manifest input verification;
- input tamper and max-row budget rejection;
- all Arrow schemas;
- cache reuse and crash-before-manifest recovery.

Ruff and `git diff --check` passed.

Combined Step06–10 regression:

```bash
/data/src/research/.venv/bin/python -m pytest -q \
  tests/test_discovery_cube.py \
  tests/test_hypothesis_generation.py \
  tests/test_phenomenon_discovery.py \
  tests/test_regime_detector.py \
  tests/test_event_detector.py
```

Result: **66 passed in 8.09s**.

## Real Bounded Integration

Command:

```bash
/usr/bin/time -v /data/src/research/.venv/bin/python \
  -m quantsage_discovery.research.discovery_cube \
  --config docs/steps/10_discovery_cube/real_integration.json \
  --artifacts-root /tmp/quantsage-step10-real
```

- Input: real Step09 Hypothesis Registry from
  `run_hypothesis_f4ab61137fcf7860a600c326b50841a2`
- Hypotheses: `H-773063daefb8`, `H-b191498c76a4`
- Mode: `plan_only`
- Run/stage:
  `run_discovery_cube_0d84cdd5f4251b2a5612fe16348060e5` /
  `stage_discovery_cube_0d84cdd5f4251b2a5612fe16348060e5`
- Trials: 24 complete proposals
- Registered cells: 8
- Budget rejected: 16
- Result rows: 8, all `PLANNED` / `EVALUATION_NOT_REQUESTED`
- Evidence rows: 8 source-hypothesis registry links
- Wall: 0.36s; max RSS: 148,360 KiB
- Cached rerun returned the same Run

The source data have unknown historical availability, so quality remains
`research_only`, `availability_unverified` and
`event_time_assumed_replay`.

Exact hashes and refs:
[real_integration_evidence.json](real_integration_evidence.json).

## Limits and Remaining Integration

- No real future-outcome price series was approved/frozen, so the real run is
  correctly `plan_only`; no empirical effect is claimed.
- `discovery_evaluate` is proven with serialized synthetic Feature, Condition
  and Price artifacts.
- Only clock-time horizons are supported; event-count horizons need a separate
  versioned contract.
- Shared Registry Run/stage, owner queue and `runs.*` RPC are not connected.
- Shared integration must validate Feature/Condition/hypothesis refs against the
  Registry and preserve the same artifact identity.
- No production migration, owner restart or Step11 execution was performed.
