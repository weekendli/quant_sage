# Phenomenon Discovery Usage

Status: Step08 artifact core and shared typed background scheduling are
implemented for label-free discovery from serialized Feature, Event and Regime
facts. This document does not authorize production deployment.

## Input Contract

The first version accepts explicit hashed artifacts:

- `feature_values` for numeric observations;
- `event_episode_table` or `event_trigger_table` for causal event context;
- `regime_state_table` for confirmed statistical states.

Every `artifact_ref` must include its payload hash and manifest URI. Only
whitelisted causal columns are read. Future return/label columns are never read
or used by a detector.

Configuration version: `phenomenon_discovery_v1`.

Implemented detector kinds:

- `tail_anomaly`
- `divergence`
- `conditional_contrast`
- `residual_structure`

Motif and nonlinear recurrence are deferred. This stage emits
`observed_unverified` Cards, never confirmed mechanisms or trading signals.

## CLI

Direct artifact-core execution:

```bash
/data/src/research/.venv/bin/python \
  -m quantsage_discovery.research.phenomena \
  --config docs/steps/08_phenomenon_discovery/real_integration.json \
  --artifacts-root /tmp/quantsage-step08-output
```

The command prints a compact JSON summary containing Run/stage IDs, counts,
quality reason and all artifact refs. The default code revision includes a hash
of the phenomenon module sources; `--code-revision` is only an explicit
compatibility override.

Shared owner execution:

```bash
python -m quantsage_discovery.cli research phenomena validate \
  --database /path/research.duckdb \
  --socket /path/owner.sock \
  --input phenomenon_run_request.json

python -m quantsage_discovery.cli research phenomena submit \
  --database /path/research.duckdb \
  --socket /path/owner.sock \
  --input phenomenon_run_request.json

python -m quantsage_discovery.cli research phenomena execute \
  --database /path/research.duckdb \
  --socket /path/owner.sock \
  run_phenomenon_...

python -m quantsage_discovery.cli research phenomena get \
  --database /path/research.duckdb \
  --socket /path/owner.sock \
  run_phenomenon_...
```

`submit` registers and freezes but does not execute. `runs.execute` writes the
queue intent; Feature, Event, Composite and Phenomenon tasks share the same
owner pool and queue limits. Use `runs.list --task-kind phenomenon` or
`phenomena list` for bounded listing.

## Outputs

- `phenomenon_registry_v1`: JSON Cards and search policy.
- `phenomenon_evidence_table_v1`: Arrow evidence with `trigger` and `control`
  roles, source artifact IDs/hashes, causal clocks and quality flags.
- `phenomenon_quality_report_v1`: row/candidate/Card counts, detector coverage
  and the explicit empty-result reason.
- `phenomenon_manifest_v1`: resolved config, exact input hashes, code revision
  and final artifact refs.

Artifacts are published atomically through `ArtifactStore`. A repeated run
with the same input bytes, facts and compatible code revision reuses the
published bundle after hash verification.

## Scientific Boundary

- A Phenomenon is a question-bearing observation, not a validated mechanism.
- Matching controls and independent-day support are reported; ranking does not
  use p-values as a primary score.
- Repeated same-clock patterns are merged into one
  `SEASONAL_BACKGROUND_SUSPECTED` Card instead of being counted as independent
  discoveries.
- Future labels cannot enter the registry. Later outcome research belongs to a
  separate validation stage.
- Unknown availability remains `research_only`, with no inferred historical
  detected time.

The bounded real example is described in
[RESULTS.md](RESULTS.md) and
[real_integration_evidence.json](real_integration_evidence.json).
