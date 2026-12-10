# Step 06 Results — Event Detector

Status: **COMPLETE**

Implementation date: 2026-11-10

## Delivered

- `event_engine_v1` strict resolved config and semantic identity.
- Frozen FeatureSet item/output selection over completed persisted Runs.
- FeatureResult value/audit artifact hash and manifest verification, unit/quality
  preflight, selected/unselected inventory and exact missing-result failures.
- Session-aligned causal 1s backward-as-of sampling, availability gating,
  max-age/staleness checks, source-gap bridge checks and unknown-audit
  `research_only` propagation.
- Prior-only median/MAD robust Z, finite discrete-change handling, directional
  thresholds, directional CUSUM, recovery state machine and four joint states.
- Point/discrete/CUSUM trigger and episode state machines with stable logical
  IDs, natural completion, right censoring, left-truncated scope carry-in and
  boundary evidence.
- Parquet score/trigger/episode tables, detector manifest, quality report and
  checkpoint artifact under the existing Registry Run/stage ledger and
  `ArtifactStore`.
- Per-batch checkpoint state contains baseline values, CUSUM, recovery timer,
  open/closed episodes, triggers and counters. Recovery resumes after the last
  checkpointed grid without replaying state transitions.
- `quantsage detector event --database ... --input ...` CLI.

## Automated Verification

Commands:

```bash
/data/src/research/.venv/bin/python -m pytest -q tests/test_event_detector.py
/data/src/research/.venv/bin/python -m pytest -q \
  tests/test_event_detector.py tests/test_research_execution.py \
  tests/test_research_queries.py tests/test_registry_duckdb.py
/data/src/research/.venv/bin/ruff check \
  quantsage_discovery/research/detectors tests/detector_fixtures.py \
  tests/test_event_detector.py quantsage_discovery/cli.py
```

Results:

- Step 06 tests: **16 passed**.
- Step 06 plus execution/query/registry regressions: **58 passed**.
- Ruff: **passed**.

The tests use serialized FeatureResult/audit Parquet and manifests. Covered
cases include defaults and strict invalid configs, hand-computed median/MAD,
current-point exclusion, inclusive thresholds, direction filters, MAD=0,
CUSUM recurrence, recovery duration, all joint states, known/unknown audit
availability, same-time and bridge gaps, stale/NA input, no signal, empty
trigger/episode tables, multi-output-style exact item selection, missing
unselected results, scope-independent overlap, full pre-scope replay,
left-truncated carry-in, fixed-audit future invariance, audit snapshot
versioning, idempotent rerun, mid-stream checkpoint crash/recovery and
publication-before-database-commit recovery.

## Real Upstream Integration

Config:

- [real_integration.yaml](real_integration.yaml)
- [real_integration_evidence.json](real_integration_evidence.json)
- Registry used for the bounded run:
  `/tmp/quantsage-step06-real-fresh-r3-20261110/research.duckdb`
- Upstream FeatureSet: `real_abc_candidates@1`
- Upstream Run: `run_979612f3321f4f7da50f0eb4aedcb9c6`
- Selected item: `obi_30s`
- Real instrument/session: `T2603`,
  `CN_STOCK:2026-01-05:continuous_morning`
- Scope: `2026-01-05T01:30:00Z` to `2026-01-05T03:30:00Z`
- Sampling / max age: `1s` / `6s`

Actual frozen upstream refs/hashes:

| Item | Feature | Result | Value hash | Audit hash |
|---|---|---|---|---|
| `obi_30s` | `feature_7d5820782df4f43302263c57@1` | `result_53604bb678f50fb2e292d705821bfe2d` | `sha256:b4e0f14bd9592f79600485fc6c48b5cc1a84cb66befdd9c6b9f0ce7a6b756330` | `sha256:405872cb554b850bd2ec4c587000d7fc54c82254fd6216bc47c73694218b481f` |

Upstream coverage/counts: 12,255 processed, 12,195 valid. The audit is
`business_window_audit_v2`, which has no historical audit `available_time`.
The Run is therefore correctly marked `research_only`,
`availability_unverified` and `event_time_assumed_replay`; score
`available_time`/`detected_time` are null. No tick-dependent formula was
recomputed.

Actual execution:

```bash
/usr/bin/time -v /data/src/research/.venv/bin/python \
  -m quantsage_discovery.cli detector event \
  --database /tmp/quantsage-step06-real-fresh-r3-20261110/research.duckdb \
  --input docs/steps/06_event_detector/real_integration.yaml \
  --score-batch-rows 1024
```

Published Run/stage:

- Run: `run_event_4628c8bce68d6fa41aeeb93ca873f8d0`
- Stage: `stage_event_4628c8bce68d6fa41aeeb93ca873f8d0`
- Config hash: `sha256:18899fa07bee3348b4b9adf3e57d920ab8b238a14d8131cb6c551de1d5a31467`
- Identity hash: `sha256:cdab6919e706e30ef50870f3385ebf1bfcca208cb64b30f9291bde6c414c1a23`
- Scores: 7,200
- Triggers: 329
- Episodes: 102 new in scope, 4 right-censored
- Detectable grid rows: 6,456
- Warm-up rows: 701
- Invalid rows (including warm-up): 744
- Non-warm-up invalid reasons: 30 `KNOWN_SOURCE_GAP`, 12 `INVALID_STALE`,
  1 `NO_INPUT`
- Completed non-left-truncated durations: 98; median 30s, p90 72s
- Unsupported FAR/detection-delay metrics correctly reported unavailable

Artifact hashes:

| Artifact | Schema | Rows | Content hash |
|---|---|---:|---|
| Scores | `detector_score_table_v1` | 7,200 | `sha256:00c045e4fe65f5b5abef042d11eb66b20396e94f077a23101798ad9279135589` |
| Triggers | `event_trigger_table_v1` | 329 | `sha256:32df74e9fda2a2b3cc65271382dd7e13b7a4707c8735517aea762b8e6d7b4cce` |
| Episodes | `event_episode_table_v1` | 102 | `sha256:d7714e635c6d190aaf89cfa2c68a156f0cd9224da8a0e7c2836f5dfab6fa08d3` |
| Quality | `event_quality_report_v1` | 1 report | `sha256:d98afab46140c7583a0d5a801af26edc1f3a64ac06edd303f35c094aaeb9b954` |
| Checkpoint | `event_checkpoint_v1` | 1 state | `sha256:1d156999d68ea85b410df6e3ca06b5c9b5f19c3b7881bb26c384ef86001be3b2` |
| Manifest | `detector_manifest_v1` | 1 | `sha256:a5cb85de96ce0e8382b6e18d23604aafd5acefd8910c6978ed3e79570a4cf9c` |

All six artifacts were independently reopened and verified against their
manifest, type/schema validator and content hash. A second CLI invocation
returned the same Run as cached/COMPLETE.

Resource measurement for the bounded fresh run:

- wall time: 1.14s
- user CPU: 1.88s; system CPU: 0.39s
- maximum RSS: 290,444 KiB
- 8 score fragments/checkpoint boundaries
- no swap

## Limits

- This is one real feature, contract, instrument and session. It is software
  and lineage validation, not evidence that the default thresholds are
  predictive or optimal.
- Current frozen business/statistical audits do not expose historical audit
  availability, so real outputs remain conservative research-only replay.
- Confidence, FAR and detection delay remain null/unavailable because no
  calibrated labels exist.
- Events and regimes are independent; no Step 07 or downstream behavior is
  included here.
