# Step 09 Hypothesis Generation Usage

Status: independent artifact-core implementation. This does not authorize a
production Registry migration or shared-owner deployment.

The CLI accepts `hypothesis_generation_v1`, verifies the source
`phenomenon_registry_v1` artifact and manifest, and publishes immutable:

- `hypothesis_registry_v1`
- `hypothesis_evidence_table_v1`
- `hypothesis_proposal_log_table_v1`
- `hypothesis_quality_report_v1`
- `hypothesis_manifest_v1`

```bash
/data/src/research/.venv/bin/python \
  -m quantsage_discovery.research.hypotheses \
  --config docs/steps/09_hypothesis_generation/real_integration.json \
  --artifacts-root /tmp/quantsage-step09
```

The config binds:

- one hashed phenomenology registry and frozen split;
- syntax-validated observable/outcome/control references;
- enabled generators G1-G6;
- legal two-sided outcome horizons;
- candidate budget, minimum sample size and deterministic seed.

Every accepted Card contains source phenomenon IDs, competing explanations,
controls, falsifiers, an outcome definition and a fixed search family. The
proposal log retains skipped, merged and accepted attempts.

No candidate contains significance, Sharpe, effect estimates or predictive
claims. Evaluation belongs to Step 10 and later.
