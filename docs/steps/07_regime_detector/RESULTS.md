# Step 07 Results — Regime Detector

Status: **COMPLETE**

Implementation date: 2026-11-10

## Delivered

- Strict, versioned `regime_engine_v1` config with all SPEC defaults,
  explicit overrides and semantic config/identity hashes.
- Frozen FeatureSet feature selection over persisted Step 05 Run refs, with
  exact feature/value/audit hashes, units, quality flags, selected/unselected
  inventory and missing-dependency preflight.
- Session-aligned causal 3s backward-as-of sampling and per-column
  `[t-30m,t)` robust normalization with 300-observation minimum, clipping,
  MAD-zero invalidation, availability limits and source-gap reset.
- Train-only NumPy SVD PCA when dimensions exceed the configured threshold;
  component count targets 85% variance without exceeding six, and unmet
  targets are reported rather than hidden.
- NumPy Gaussian HMM with diagonal covariance, configured persistent
  transition initialization, ten seeded initializations, stable scaled
  forward-backward EM, per-session independent sequence lengths and complete
  attempt/convergence/likelihood records.
- Frozen trading-day walk-forward schedule with integer R/H fields, calendar
  anchor independent of publish scope, planned validity, latest-batch overlap
  selection, `skip_day` and `use_previous` fallback, model age/overdue days,
  degraded flags and no future-model or intraday-switch path.
- Centroid matching by minimum squared Euclidean cost in common standardized
  feature space, deterministic lexicographic tie-break, PCA inverse mapping and
  versioned label lineage.
- Online forward filtering only, complete posterior, raw/confirmed states,
  margin/confidence bands, strict two-point confirmation, actual 9s minimum
  emergence time and no backfilled transition time.
- State/transition/episode Parquet tables, manifest, quality report and
  per-batch checkpoint containing filter posterior, candidate/confirmed state,
  open/closed episode and counters.
- `quantsage detector regime --database ... --input ...` CLI. Step 06 is not
  imported or required by the event/regime execution path.

## Automated Verification

Commands:

```bash
/data/src/research/.venv/bin/python -m pytest -q tests/test_regime_detector.py
/data/src/research/.venv/bin/python -m pytest -q \
  tests/test_event_detector.py tests/test_regime_detector.py \
  tests/test_research_execution.py tests/test_research_queries.py \
  tests/test_registry_duckdb.py
/data/src/research/.venv/bin/ruff check quantsage_discovery tests src examples
git diff --check
```

Final focused results:

- Step 07 tests: **18 passed**.
- Step 06+07 plus execution/query/registry: **76 passed**.
- Code/tests Ruff: **passed**.
- `git diff --check`: **passed**.
- Full suite outside sandbox (required for real Unix-socket tests):
  **444 passed, 1 existing Starlette deprecation warning**.

The tests cover versioned defaults and strict R/H integer rejection, hand
forward filtering, deterministic multi-sequence HMM training, PCA activation,
train-only transform behavior, R=H=1, R=H=5, H>R planned reuse, H<R missing
day, scope-independent anchors, `skip_day`, `use_previous`, old-model age and
overdue evidence, no-compliant-model output, 19 versus 20 valid training-day
gates, label permutation matching and lexicographic ties, unknown audit
availability, constant/degenerate training data, future-prefix invariance,
strict confirmation timing, invalid-point episode censoring, audit snapshot
versioning, checkpoint crash/recovery and idempotent rerun.

The repository-wide `ruff check .` still reports four pre-existing issues in
`docs/acceptance/2026-11-08/create_treasury_3plus5_study.py` and
`docs/references/inspect_l2_sample.py`; those unrelated files were not changed.

## Real Upstream Integration

Config:

- [real_integration.yaml](real_integration.yaml)
- [real_integration_evidence.json](real_integration_evidence.json)
- Registry used for the bounded run:
  `/tmp/quantsage-step07-real-20261110/research.duckdb`
- Upstream FeatureSet: `real_abc_candidates@1`
- Upstream Run: `run_979612f3321f4f7da50f0eb4aedcb9c6`
- Features: `obi_30s`, `wobi_1m`
- Real instrument/session: `T2603`,
  `CN_STOCK:2026-01-05:continuous_morning`
- Scope: `2026-01-05T01:30:00Z` through
  `2026-01-05T03:30:00Z`

Actual frozen upstream refs/hashes:

| Item | Feature | Result | Value hash | Audit hash |
|---|---|---|---|---|
| `obi_30s` | `feature_7d5820782df4f43302263c57@1` | `result_53604bb678f50fb2e292d705821bfe2d` | `sha256:b4e0f14bd9592f79600485fc6c48b5cc1a84cb66befdd9c6b9f0ce7a6b756330` | `sha256:405872cb554b850bd2ec4c587000d7fc54c82254fd6216bc47c73694218b481f` |
| `wobi_1m` | `feature_d7df17d890419708aee03702@1` | `result_9194ecb76f398d2611455030857d2539` | `sha256:0536e1e866039c74ef3e752180431796e2d9cd6bb5ebcef00c7d689bd3746108` | `sha256:89888565815115ce051d3c4519bb8ea0c03b69ff9ba59c1105abef6d5257d920` |

Result:

```bash
/usr/bin/time -v /data/src/research/.venv/bin/python \
  -m quantsage_discovery.cli detector regime \
  --database /tmp/quantsage-step07-real-20261110/research.duckdb \
  --input docs/steps/07_regime_detector/real_integration.yaml \
  --state-batch-rows 512
```

- Run: `run_regime_58c264ceda0c3af72ad95172ee65d985`
- Stage: `stage_regime_58c264ceda0c3af72ad95172ee65d985`
- Config hash: `sha256:1bf5b745b2399870a145fbc7b3a9f5246bf856984559c443012b905b5f4e74d1`
- Identity hash: `sha256:122a2cba851ad186ea0711d72d7ca30026edce3e36e38034a992c22b3c3ba099`
- Schedule anchor: `2020-01-02`, the frozen split's first authorized
  inference date; it does not depend on the publish scope.
- Actual valid prior training days for both required target models: **0**.
- Required minimum: **20**.
- Model status: `MODEL_UNAVAILABLE`.
- Machine reason: `INSUFFICIENT_HISTORY`.
- No market HMM was fit; no threshold or history gate was lowered.
- State table: 2,400 3s slots, all `MODEL_UNAVAILABLE`.
- Raw/confirmed state and probabilities remain null/empty.
- Transition and episode tables are valid and empty.

Artifacts:

| Artifact | Schema | Rows | Content hash |
|---|---|---:|---|
| States | `regime_state_table_v1` | 2,400 | `sha256:5728a82e4d6d464c0b8662ecf9f5842692acb50ae1d41e7184d52a73fdf1831c` |
| Transitions | `regime_transition_table_v1` | 0 | `sha256:dfec22f45d4ca15a19ba4d2890676fe8fdb4ffe109d11f00dc1e3f91b39f41ef` |
| Episodes | `regime_episode_table_v1` | 0 | `sha256:881c25f1757912ddad67cb2f7d79fb5bba1b61cde7f973bbb0d03a5e832f0da4` |
| Quality | `regime_quality_report_v1` | 1 report | `sha256:88f657d7924c3d6c31e37e1269f6b01df1bccff877d0840c49fc9b858de91992` |
| Checkpoint | `regime_checkpoint_v1` | 1 state | `sha256:39216f54cdb206461a321deafc55d2e9c831cb29f5042a3106b9a80006fb289d` |
| Manifest | `regime_manifest_v1` | 1 | `sha256:99074a2bad73d6f7fd68253cc35a364adb927374d28dbe7563ea2799dcb94dd6` |

All artifacts were reopened and verified with their manifest, schema validator
and content hash. A second CLI invocation returned the same Run as
cached/COMPLETE.

Resource measurement:

- wall time: 1.16s
- user CPU: 2.00s; system CPU: 0.24s
- maximum RSS: 291,356 KiB
- no swap

## Limits

- The synthetic tests prove software/algorithm behavior, not market regime
  validity. Their reduced history gates are explicitly fixture-only.
- The bounded real upstream set does not contain 20 prior valid trading days,
  so the only valid real conclusion is `INSUFFICIENT_HISTORY`.
- Raw L2 availability and audit availability remain unknown; real outputs stay
  research-only. Future-response separation and economic naming are not
  evaluated.
- No retrospective Viterbi/smoothed sequence is generated or exposed as an
  online state.
