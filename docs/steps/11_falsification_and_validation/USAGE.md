# Step 11 — Falsification and Validation Usage

Status: shared Registry, typed owner queue, RPC and CLI are implemented and
isolated-tested. This document does not authorize a production migration or a
real holdout use.

## Inputs

`falsification_validation_v1` requires:

- frozen Cube manifest, trial, cell, result and discovery-evidence artifacts;
- a hashed chronological split manifest;
- explicit discovery, development and final-holdout ranges;
- purge and embargo durations;
- experiment-to-cell assignments and expected effect direction;
- a predeclared multiple-testing family;
- bounded row, hypothesis and bootstrap budgets.

`evaluation_mode=report_only` consumes no development or holdout evidence. It is
appropriate when the upstream Cube is still `plan_only`.

`evaluation_mode=full` additionally requires immutable development, independent
holdout and placebo Parquet artifacts. The engine does not load raw labels
directly.

## Shared request

The owner accepts `falsification_run_request_v1` with exactly one inline
configuration or hashed local config reference:

```json
{
  "schema_version": "falsification_run_request_v1",
  "request_key": "my-falsification-request",
  "created_by": {
    "kind": "agent",
    "id": "my-agent"
  },
  "config_ref": {
    "uri": "file:///absolute/path/falsification.json",
    "content_hash": "sha256:<64 lowercase hex>"
  }
}
```

Use `falsification_config` instead of `config_ref` only when the complete
strict configuration is intentionally part of the request.

## Owning and executing

Start the owner on a private same-UID socket:

```bash
install -d -m 700 /tmp/quantsage-owner

python -m quantsage_discovery.cli research owner serve \
  --database /absolute/path/research.duckdb \
  --socket /tmp/quantsage-owner/owner.sock
```

Validate, submit, queue and inspect:

```bash
quantsage research falsifications validate \
  --database /absolute/path/research.duckdb \
  --socket /tmp/quantsage-owner/owner.sock \
  --input request.json

quantsage research falsifications submit \
  --database /absolute/path/research.duckdb \
  --socket /tmp/quantsage-owner/owner.sock \
  --input request.json

quantsage research runs execute \
  --database /absolute/path/research.duckdb \
  --socket /tmp/quantsage-owner/owner.sock \
  run_falsification_<identity>

quantsage research runs get \
  --database /absolute/path/research.duckdb \
  --socket /tmp/quantsage-owner/owner.sock \
  run_falsification_<identity>

quantsage research runs list \
  --database /absolute/path/research.duckdb \
  --socket /tmp/quantsage-owner/owner.sock \
  --task-kind falsification --limit 50
```

Equivalent RPC methods are `falsifications.validate`, `falsifications.submit`,
`falsifications.get`, `falsifications.list`, and generic
`runs.execute|resume|get|list`.

Submission is durable but does not execute work. Execution requires an explicit
`runs.execute`/`runs.resume` call or queue dispatch by the owner.

## Holdout discipline

A full-mode holdout is protected in two ways:

1. Before any holdout payload is hashed, parsed or evaluated, the shared
   Registry atomically claims every `(hypothesis_id, split_id)` pair for the
   Run. A different Run with an overlapping pair is rejected with
   `HOLDOUT_ALREADY_USED`; retrying the same Run is idempotent.
2. A persisted holdout-ledger artifact records prior and current uses. Supply
   it as `prior_holdout_ledger_ref` when a holdout was consumed outside the
   current Registry. Prior use is rejected before the new holdout artifact is
   read.

A full run emits a new ledger containing prior and current uses. A
`report_only` Run neither claims nor emits holdout use.

## Inference

- Outcomes are aggregated to one effect per trading day.
- Confidence intervals use a deterministic trading-day block bootstrap.
- Null tests use exact day sign flips for up to 15 blocks and seeded resampling
  above that threshold.
- Benjamini-Hochberg correction is applied within each declared search family.
- Matched-control/placebo evidence is a separate structural check.
- A discovery-only result cannot become `SUPPORTED_IN_SCOPE`; a frozen
  independent holdout must reproduce its direction.

Supported means only that the frozen tests in the named scope did not refute
the candidate. It does not establish a mechanism, future return or tradability.

## Standalone artifact command

For independent research, the core can still run without the shared Registry:

```bash
python -m quantsage_discovery.research.falsification \
  --config path/to/falsification.json \
  --artifacts-root /tmp/quantsage-falsification
```

The command may write only under the supplied artifacts root. The standalone
path enforces the artifact ledger but has no Registry-wide claim; use the owner
path for shared holdout protection.
