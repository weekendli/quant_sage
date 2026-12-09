# Step 09 Hypothesis Generation — Results

Status: **ARTIFACT CORE COMPLETE; SHARED REGISTRY/OWNER SCHEDULING NOT YET
CONNECTED**.

Implementation date: 2026-11-13

## Delivered

- Strict `hypothesis_generation_v1` config with hashed Phenomenon Registry,
  frozen split, observable/outcome/control dictionary, legal horizons,
  two-sided outcome direction, generator allowlist, deterministic seed and
  candidate budgets.
- All six rule-based generators:
  - G1 rare/weak signal
  - G2 sparse interaction
  - G3 low-dimensional residual projection
  - G4 local/multiscale
  - G5 conditional/subgroup
  - G6 nonlinear/symbolic
- Deterministic applicability rules and explicit skip reasons from the
  observed Phenomenon Card shape.
- Every accepted Hypothesis Card has at least two competing explanations, at
  least one control, falsifiers, an observable/outcome definition and a
  pre-registered search family.
- Stable `H-...` identities and semantic deduplication that merges equivalent
  hypotheses while preserving all source phenomenon IDs.
- Full proposal log for accepted, merged and skipped candidates.
- Schema-complete `hypothesis_registry_v1`,
  `hypothesis_evidence_table_v1`, `hypothesis_proposal_log_table_v1`,
  `hypothesis_quality_report_v1` and `hypothesis_manifest_v1` artifacts.
- Atomic publication, cache reuse and crash-before-manifest rollback.
- No LLM dependency, no future outcome use and no empirical-significance claim.

Primary code:

- `quantsage_discovery/research/hypotheses.py`
- `quantsage_discovery/research/hypothesis_schemas.py`
- `tests/test_hypothesis_generation.py`
- [USAGE.md](USAGE.md)
- [real_integration.json](real_integration.json)

## Acceptance Verification

| Check | Result | Evidence |
|---|---|---|
| All six generators called on deterministic Cards | PASS | `test_all_six_generators_emit_falsifiable_structured_cards` |
| Every Card has falsifier, outcome, control and failure criterion | PASS | Same test plus schema assertions |
| Unknown/unsupported observable rejected | PASS | `test_unknown_observable_and_non_two_sided_outcome_are_rejected` |
| Same seed/snapshot reproduces IDs | PASS | `test_seed_and_registry_snapshot_reproduce_identical_identities` |
| No empirical significance or Sharpe before evaluation | PASS | `test_hypothesis_cards_contain_no_empirical_result_claims` |
| Full proposal log and deterministic budget | PASS | `test_generative_budget_is_deterministic_and_logged` |
| Empty input remains schema-valid | PASS | `test_empty_registry_publishes_schema_complete_empty_bundle` |
| Cache and fault recovery | PASS | Bundle idempotence and pre-manifest failure tests |
| Future-label fields cannot enter semantic identity | PASS | Future-label invariance test |

Commands:

```bash
/data/src/research/.venv/bin/python -m pytest -q \
  tests/test_hypothesis_generation.py

/data/src/research/.venv/bin/ruff check \
  quantsage_discovery/research/hypotheses.py \
  quantsage_discovery/research/hypothesis_schemas.py \
  tests/test_hypothesis_generation.py

git diff --check
```

Results: **10 passed**; Ruff and `git diff --check` passed.

Combined Step06–09/artifact regression:

```text
tests/test_hypothesis_generation.py
tests/test_phenomenon_discovery.py
tests/test_event_detector.py
tests/test_regime_detector.py
tests/test_audit_storage.py

70 passed in 8.11s
```

## Real Bounded Integration

The real command consumes the existing T2503 Step08 Phenomenon Registry:

```bash
/data/src/research/.venv/bin/python \
  -m quantsage_discovery.research.hypotheses \
  --config docs/steps/09_hypothesis_generation/real_integration.json \
  --artifacts-root /tmp/quantsage-step09-real-r5Uzej
```

- Source phenomenon: `P-4875b080da17`
- Run/stage:
  `run_hypothesis_f4ab61137fcf7860a600c326b50841a2` /
  `stage_hypothesis_f4ab61137fcf7860a600c326b50841a2`
- Code revision: `hypothesis_generation_v1+source:090d3e6a58ea3053`
- Attempts: 6
- Accepted hypotheses: 2
- G2 Card: `H-773063daefb8`
- G4 Card: `H-b191498c76a4`
- Evidence rows: 2
- Wall time: 0.35 s
- Maximum RSS: 144,168 KiB

The source Card is a divergence, so only G2 and G4 are applicable. G1/G3/G5/G6
are covered by the synthetic serialized test fixture. All generated output is
still `proposed`, `two_sided` and unevaluated.

Detailed refs and hashes:
[real_integration_evidence.json](real_integration_evidence.json).

## Limits and Remaining Integration

- Shared Registry Run/stage, owner queue and `runs.*` RPC are not connected.
- Observable/control/outcome refs are strict strings in the independent core;
  shared Registry existence validation belongs to the integration branch.
- One real Phenomenon Card does not exercise all six generators.
- No empirical significance, uncertainty estimate, Sharpe value or causal
  mechanism is produced before Step 10 evaluation.
- No production migration, owner restart or Step 10 implementation was
  performed.
