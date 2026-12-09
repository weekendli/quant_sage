# Step 11 Falsification & Validation — Results

Status: **COMPLETE (ISOLATED SHARED-REGISTRY VALIDATION).**

Implementation date: 2026-11-13

The real upstream verification is report-only because the available Step 10
Cube is `plan_only`. Full inference and holdout behavior are proven with
serialized synthetic evidence, not with real future outcomes.

## Delivered

- Strict `falsification_validation_v1` configuration with frozen Cube
  manifest/trials/cells/results/evidence refs and verified content hashes.
- Explicit chronological discovery/development/final-holdout windows with
  purge and embargo validation.
- One-time holdout discipline at two levels:
  - a persisted ledger keyed by `(hypothesis_id, split_id)`;
  - an atomic shared-Registry claim written before holdout payload
    verification or inference.
- Prior ledger use is rejected before holdout bytes are read. A different
  tuned candidate Run is rejected from the Registry claim before holdout bytes
  are read; retrying the same Run remains idempotent.
- Trading-day block effects, deterministic bootstrap intervals and exact
  sign-flip null tests for small block counts.
- Benjamini-Hochberg correction within each declared search family, while
  preserving the full Cube search-family size.
- Matched-control and placebo structural checks. Full mode requires
  development, independent holdout and placebo evidence.
- Verdict vocabulary:
  `SUPPORTED_IN_SCOPE`, `INCONCLUSIVE`, `FALSIFIED_BY_TEST`,
  `FAILED_REPLICATION`, `INVALID_DATA`, `NOT_TESTABLE`.
- Clock/split leakage filtering: evidence whose target crosses a boundary is
  excluded before inference.
- Schema-complete registry, report, per-test, evidence, holdout-ledger, quality
  and manifest artifacts with atomic publication and cache reuse.
- Shared Registry Run/stage persistence with:
  - deterministic `run_falsification_<identity>` and
    `stage_falsification_<identity>` IDs;
  - request-key idempotency and identity conflict rejection;
  - `task_kind=falsification` owner dispatch and recovery;
  - `falsifications.validate|submit|get|list` RPC methods;
  - generic `runs.execute|resume|get|list` routing;
  - `quantsage research falsifications ...` CLI support;
  - artifact health verification, progress and verdict counts.
- Arrow schemas:
  - `falsification_report_table_v1`
  - `falsification_test_table_v1`
  - `falsification_evidence_table_v1`
  - `falsification_registry_v1`
  - `falsification_holdout_ledger_v1`
  - `falsification_quality_report_v1`
  - `falsification_manifest_v1`

Primary code:

- `quantsage_discovery/research/falsification.py`
- `quantsage_discovery/research/falsification_scheduling.py`
- `quantsage_discovery/research/falsification_schemas.py`
- `quantsage_discovery/core/registry.py`
- `quantsage_discovery/research/service.py`
- `quantsage_discovery/research/rpc.py`
- `quantsage_discovery/research_cli.py`
- `tests/test_falsification.py`
- `tests/test_falsification_scheduling.py`

## Focused verification

Exact command:

```bash
/data/src/research/.venv/bin/python -m pytest -q \
  tests/test_falsification.py tests/test_falsification_scheduling.py
```

Result: **20 passed in 2.58s**.

Ruff command:

```bash
/data/src/research/.venv/bin/python -m ruff check \
  quantsage_discovery/core/registry.py \
  quantsage_discovery/research/falsification.py \
  quantsage_discovery/research/falsification_scheduling.py \
  quantsage_discovery/research/falsification_schemas.py \
  quantsage_discovery/research/service.py \
  quantsage_discovery/research/rpc.py \
  quantsage_discovery/research_cli.py \
  tests/test_falsification.py tests/test_falsification_scheduling.py
```

Result: passed.

Covered acceptance cases:

- injected S3-like effect accepted only when discovery and holdout agree;
- reversed holdout produces `FAILED_REPLICATION`;
- placebo effect equal to the candidate produces `FALSIFIED_BY_TEST`;
- a multiple-testing null universe produces no supported claim after BH;
- invalid evidence produces `INVALID_DATA`;
- empty evidence produces `NOT_TESTABLE / NO_EVIDENCE_ROWS`;
- target windows crossing the final split boundary are excluded;
- prior-ledger and shared-Registry holdout reuse are rejected before newly
  corrupted holdout bytes are inspected;
- report-only plan-only Cube produces `NOT_TESTABLE` without holdout access;
- request/config/input tampering and invalid purge gaps are rejected;
- validate, submit, idempotent replay, queue claim, execute, get and list work
  through the shared Registry and owner RPC;
- an owner client disconnect does not prevent background completion;
- failed execution retries to completion;
- an orphan published bundle is adopted without recomputation;
- corrupt completed output is reported as `ARTIFACT_INVALID`;
- all Arrow schemas, atomic bundle publication and deterministic cache reuse
  are independently reopened and verified.

## Whole-repository regression

Exact command:

```bash
/data/src/research/.venv/bin/python -m pytest -q
```

Result: **617 passed, 1 third-party deprecation warning in 130.18s**.

The warning is Starlette's `anyio.abc.BlockingPortal` deprecation under the
installed test dependency; it is not emitted by Step 11 code.

## Real bounded integration

Input is the real Step 10 `plan_only` Cube:
`run_discovery_cube_0d84cdd5f4251b2a5612fe16348060e5`.

A temporary same-UID ResearchService owner was started with:

```bash
/data/src/research/.venv/bin/python -m quantsage_discovery.cli research owner serve \
  --database /tmp/quantsage-step11-shared-owner-v1/research.duckdb \
  --socket /tmp/quantsage-step11-shared-owner-v1/owner.sock
```

The request was then exercised through RPC and the CLI:

```bash
quantsage research falsifications validate \
  --database /tmp/quantsage-step11-shared-owner-v1/research.duckdb \
  --socket /tmp/quantsage-step11-shared-owner-v1/owner.sock \
  --input docs/steps/11_falsification_and_validation/real_integration_request.json

quantsage research falsifications submit \
  --database /tmp/quantsage-step11-shared-owner-v1/research.duckdb \
  --socket /tmp/quantsage-step11-shared-owner-v1/owner.sock \
  --input docs/steps/11_falsification_and_validation/real_integration_request.json

quantsage research runs execute \
  --database /tmp/quantsage-step11-shared-owner-v1/research.duckdb \
  --socket /tmp/quantsage-step11-shared-owner-v1/owner.sock \
  run_falsification_27ec3b125b1b5ded429a0c98ebb3ee01

quantsage research runs get \
  --database /tmp/quantsage-step11-shared-owner-v1/research.duckdb \
  --socket /tmp/quantsage-step11-shared-owner-v1/owner.sock \
  run_falsification_27ec3b125b1b5ded429a0c98ebb3ee01

quantsage research runs list \
  --database /tmp/quantsage-step11-shared-owner-v1/research.duckdb \
  --socket /tmp/quantsage-step11-shared-owner-v1/owner.sock \
  --task-kind falsification --limit 10
```

Observed result:

- Run:
  `run_falsification_27ec3b125b1b5ded429a0c98ebb3ee01`
- Stage:
  `stage_falsification_27ec3b125b1b5ded429a0c98ebb3ee01`
- Identity:
  `sha256:27ec3b125b1b5ded429a0c98ebb3ee01921424c8df6af08263c7b9d797da2cf1`
- Hypotheses: `H-773063daefb8`, `H-b191498c76a4`
- Reports: 2, both `NOT_TESTABLE / EVALUATION_NOT_REQUESTED`
- Test rows: 8
- Evidence rows: 0
- Holdout accessed or claimed: false
- Dispatch: attempt 1, `DONE`
- Repeated submit and execute: reused the same Run and cached bundle
- Wall time including owner startup/RPC: 0.564s
- Stage compute: 61.326ms; core execution: 29.698ms
- All upstream and output hashes/schemas were reopened and verified

This is an honest report-only validation because the real Cube has no
future-outcome evaluation. It does not claim an empirical effect, market
significance, holdout validation or tradability.

Detailed refs/hashes:
[real_integration_evidence.json](real_integration_evidence.json).

## Limits

- Full evaluation is proven with serialized synthetic evidence, not a real
  frozen future-outcome artifact.
- The shared Registry claim protects full-mode holdout use within that
  Registry. Holdout use outside it still requires the persisted prior ledger.
- No production Registry migration, production owner restart, Step 10 owner
  scheduling, or Step 12 execution was performed.
