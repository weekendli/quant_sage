# QuantSage Discovery Engine

QuantSage is a Python framework for reproducible empirical research over irregular market data. It implements Step 01 workflow, CFFEX L2 onboarding (Step 02), the 02-A source adapter, Step 03 primitives, 04-A ready business windows, 05-A/05-B statistics, the ready Step 02–05 A/B/C closure, Step 06 events, Step 07 regimes, isolated-validated Step 08 phenomenon discovery and Step 11 falsification/validation, plus typed Event/Composite execution. Step 09 hypothesis generation and Step 10 Discovery Cube have implemented partial artifact cores. F07/F08 aggregation and real user market metadata remain blocked; Step 12 remains unimplemented. See the per-step and per-module RESULTS files under `docs/`.

## Install and verify

Use an isolated project environment so the shared machine environment stays untouched:

```bash
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[dev,webui]'
python -m pytest
```

The command line is available as `quantsage` after installation, or as `python -m quantsage_discovery.cli`.

## Research Web UI

The read-only Research Web UI uses FastAPI, Jinja2 and local static assets. It
connects only to an existing same-user research owner over the Unix socket; the
Web process never opens the DuckDB registry or a market-data file. Install the
optional Web dependencies, start the owner separately, then start the UI:

The WebUI now includes a source-complete Scheduler submodule at `/scheduler`:
four task kinds, all/executing/queued/not-queued/terminal views, owner and queue
capacity evidence, bounded task details, deep links, and 5-second refresh with
pause and stale/offline handling. Its isolated acceptance and limits are in the
[Scheduler results](docs/modules/webui/scheduler/RESULTS.md). The active Brighton
owner/WebUI are still running pre-Scheduler code; this source delivery does not
authorize or perform their restart/deployment.

```bash
python -m pip install -e '.[webui]'
install -d -m 700 /tmp/quantsage-owner

quantsage research owner serve \
  --database /absolute/path/research.duckdb \
  --socket /tmp/quantsage-owner/owner.sock

quantsage-webui \
  --database /absolute/path/research.duckdb \
  --socket /tmp/quantsage-owner/owner.sock \
  --host 127.0.0.1 \
  --port 8765
```

Open `http://127.0.0.1:8765`. The CLI rejects non-loopback binds. The UI does
not create studies, register datasets, freeze FeatureSets, execute calculations,
or manage the owner lifecycle. See the [Web UI results and verification
record](docs/modules/webui/RESULTS.md) for supported workflows, real-data
evidence and screenshots, including the Scheduler submodule.

The Brighton LAN deployment is published at
`http://192.168.1.102:8765/` and linked from
`http://192.168.1.254/#quantsage-webui`. It uses nginx with an
`192.168.1.0/24` ACL while the Web backend remains loopback-only on
`127.0.0.1:8766`. A non-loopback bind requires the explicit CLI switch:

```bash
quantsage-webui \
  --database /absolute/path/research.duckdb \
  --socket /absolute/path/owner.sock \
  --host 0.0.0.0 \
  --port 8765 \
  --allow-lan \
  --trusted-host 192.168.1.102
```

Do not use `--allow-lan` without an external access boundary and trusted Host
configuration.

## Implemented onboarding

The onboarding stages read the local Parquet catalog using a frozen source inventory, normalize and validate records, quarantine invalid rows, and publish a single `onboarding.json` entry with artifact manifests. The raw data is machine-local and is not stored in this repository. The completed production run and its independent consumer audit are recorded in [Step 02 results](docs/steps/02_data_onboarding/RESULTS.md); the baseline template is [configs/full_79months.yaml](configs/full_79months.yaml). The run's resolved configuration and output artifacts are retained under the ignored `artifacts/step02/` directory.

The completed run ID is `step02-full79-20261103-r1`. Use the linked results and published artifacts to inspect that run.

## CLI

The generic explicit research-batch increment can now be exercised with isolated arithmetic data:

```bash
python -m tests.research_demo
```

It runs a small batch, expands dates, then adds a feature, printing fresh/reused work counts and saving configs/plans/reports under a new `/tmp` directory. This does not implement L2/catch22 or scientific effect validation. See [batch increment results and provider API](docs/steps/01_workflow_engine/RESEARCH_BATCH_RESULTS.md) and the [target domain model](docs/DOMAIN_MODEL.md).

The supplied example validates with an empty stage graph. The engine reports that no work will run; it does not invent production stages.

```bash
quantsage validate --config docs/examples/quant_discovery.yaml
quantsage plan --config docs/examples/quant_discovery.yaml
quantsage run --config docs/examples/quant_discovery.yaml
```

Configure Python stage plugins under `workflow.stages` to execute work. A plugin entry can set cache-scope paths explicitly:

```yaml
workflow:
  stages:
    - import: my_research.onboard:OnboardStage
      config_keys:
        - input
        - market.calendar_id
      partitioned: false
```

With plugins registered, inspect the graph, run or resume it, inspect its stage states and list or explain artifacts:

```bash
quantsage plan --config workflow.yaml --from onboard --until atlas
quantsage run --config workflow.yaml --partition-scope trade_date=2026-01-05,instrument_id=TF2603
quantsage run --resume run_0123456789abcdef
quantsage run --config workflow.yaml --force-stage onboard
quantsage status --run-id run_0123456789abcdef --config workflow.yaml
quantsage artifacts --run-id run_0123456789abcdef --stage onboard
quantsage explain --artifact-id art_<sha256>
```

`--only stage_name` runs that stage only when its dependencies have valid cached artifacts. `--from` and `--until` include their named boundaries; dependencies outside the selected range must be available from cache. A resumed run restores its original partitions and selection when those options are omitted.

## Stage extension API

Stages are ordinary Python objects. They validate their inputs, write outputs through the per-stage transaction, and return artifact references. Register validators in `register_validators` so cache hits receive the same schema and content checks as new output. The transaction validates every returned output before atomically publishing the complete stage bundle.

```python
from pathlib import Path

from quantsage_discovery.core import ArtifactStore, RunContext, StageResult


class ExampleStage:
    name = "example"
    version = "1.0"
    dependencies = ()
    config_keys = ("example.threshold",)
    partitioned = True

    def register_validators(self, store: ArtifactStore) -> None:
        def check_json(path: Path) -> None:
            import json

            value = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(value, dict) or "rows" not in value:
                raise ValueError("expected a JSON object with rows")

        store.register_validator("example_rows", "1.0", check_json)

    def validate(self, ctx: RunContext, inputs) -> None:
        if ctx.partition_keys.get("trade_date") is None:
            raise ValueError("trade_date partition is required")

    def execute(self, ctx: RunContext, inputs) -> StageResult:
        ref = ctx.artifact_transaction.write_json(
            "rows",
            {"rows": []},
            artifact_type="example_rows",
            schema_version="1.0",
            row_count=0,
        )
        return StageResult(artifacts={"rows": ref}, metrics={"rows": 0})
```

Stages can stream large files directly into the transaction with `reserve_output(alias, relative_path=...)`, then call `register_output(alias)` after the writer closes. `final_ref(ref)` returns the post-commit URI for embedding in a sibling manifest. Returning a prior input ref as a new output is rejected; create a new transaction-owned artifact to preserve stage provenance.

`RunContext` exposes the full validated config, scoped `stage_config`, partition keys, the fixed seed, artifact store and transaction, structured logger, snapshot/split/as-of metadata and resource limits. A stage can declare `config_keys` as dotted paths; omitted keys mean the full normalized config participates in its cache key. A changed cache identity flows to descendants through each produced artifact's cache provenance.

All payloads require a validator registered for `(artifact_type, schema_version)`. `ArtifactStore.register_json_schema` supports common structural checks for JSON; Parquet and domain-specific validators should inspect physical schemas and required contract metadata with the relevant library.
