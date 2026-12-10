# Step 10 Discovery Cube Usage

Status: independent `discovery_cube_v1` artifact core. It is not yet connected
to the shared owner/RPC scheduler.

## Modes

- `plan_only`: generate a frozen Feature × Condition × Horizon candidate grid
  and complete trial ledger without reading outcome labels.
- `discovery_evaluate`: additionally require hashed Feature, Condition and Price
  observation Parquet artifacts. Labels are generated only inside the frozen
  discovery scope.

`plan_only` is the safe mode when a real future-outcome series has not been
approved. It must not be presented as an empirical result.

## CLI

```bash
python -m quantsage_discovery.research.discovery_cube \
  --config docs/steps/10_discovery_cube/real_integration.json \
  --artifacts-root /tmp/quantsage-step10-real
```

Outputs:

- `cube_registry_v1`
- `cube_cell_table_v1`
- `cube_trial_table_v1`
- `cube_result_table_v1`
- `cube_evidence_table_v1`
- `cube_quality_report_v1`
- `cube_manifest_v1`

## Evaluation inputs

For `discovery_evaluate`, each Feature and Condition specification requires a
full `series_ref` whose Parquet payload has:

```text
event_time, available_time, instrument_id, trade_date, session_id, value
```

The outcome price series requires the same timing/partition columns plus
`price`.

Clock-time labels use `decision_time + horizon`. The default
`backward_asof` policy requires the valuation observation to be at or before
the target and within `outcome_max_age`. `at_or_after` is explicit and records
`horizon_age_ms`, but waiting after the horizon is flagged as execution delay.
Labels crossing the discovery scope are censored.

## Search and holdout policy

- Candidate IDs and cells are generated before any outcome rows are read.
- Every accepted, duplicate and budget-rejected proposal remains in the trial
  table.
- `fit_split` is `discovery`; final holdout is not used for cell generation.
- `PROMISING_FOR_VALIDATION` is a Discovery-split screening status only. It is
  not confirmation, a holdout result or evidence of tradability.

## Current limits

- Only `clock_time` horizons are enabled. Event-count horizons require a
  separate versioned definition.
- Matching currently uses condition-false observations in the same session and
  nearest decision time. More complex control dictionaries belong to the shared
  integration layer.
- No second queue is created; owner/scheduler integration remains pending.
