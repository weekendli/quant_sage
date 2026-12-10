# Production Registry v9 Readiness

Status: **migration validated; production startup gate not passed**. No
production write, migration, owner restart or deployment was performed.

Evidence:
[PRODUCTION_V9_READINESS_EVIDENCE.json](PRODUCTION_V9_READINESS_EVIDENCE.json).
Benchmark tool:
`scripts/benchmark_owner_startup.py`.

## What v9 Migrates

Migration v9 changes only the research dispatch metadata:

- Add `research_dispatch_queue.task_kind`, defaulting existing rows to
  `feature`.
- Backfill existing queue rows to `feature`.
- Add the kind/status queue index.
- Create the initially empty `detector_run_requests` request-key binding table.
- Add its `(task_kind, run_id)` index.
- Append the v9 checksum/version row to `schema_migrations`.

Runs, Stage rows, FeatureResults, links, health history, Studies, FeatureSets
and artifact payloads are not rewritten. Historical Event request keys are not
backfilled.

The most recent complete v8 snapshot contained:

| Object | Rows |
|---|---:|
| Runs | 33 |
| Stage Runs | 37,338 |
| FeatureResults | 35,339 |
| Run result links | 35,392 |
| FeatureResult health checks | 700 |
| Dispatch queue | 33 |

The queue payload was only a few KiB. After migration, all 33 rows were
`task_kind=feature`; `detector_run_requests` was empty and all historical rows
remained readable.

## Measured Migration Result

Original 1.5 GiB v8 snapshot plus 5.5 MiB WAL:

- v8 database SHA-256:
  `sha256:1db0d67fe066e32f6d46fe5e453efcb4d7f679f0174340e930037b9a481a8b46`
- v8 WAL SHA-256:
  `sha256:6bd8e3b73fcf9aa84a6da51b6d4609a3a2e7386620b10669da875e8ae9142d04`

Control copy, opening and CHECKPOINT without v9:

- raw open/WAL replay: `0.331 s`
- explicit CHECKPOINT: `3.198 s`
- 18.0 MiB physical growth from the original snapshot

Migration copy, using `Registry(path)`:

- initialization including WAL replay, v9 DDL and CHECKPOINT: `2.821 s`
- close: `0.065 s`
- process wall time: `3.01 s`
- maximum RSS: `861,812 KiB`
- migration-specific growth over the control: `2,621,440 B` = `2.5 MiB`
- final schema versions: `1..9`
- WAL after CHECKPOINT: `0`

The production DB+WAL currently occupies approximately `1.782 GB + 7.6 MB`.
Plan a backup of at least `1.8 GB`; `/data` had about 131 GB free.

## Startup Benchmark

The benchmark records:

- owner process spawn;
- Unix socket appearance;
- first successful `owner.status` response;
- optional `recovery.phase=READY`;
- elapsed wall time, CPU, maximum RSS, stdout/stderr and DB/WAL sizes.

Observed isolated runs:

| Case | Socket ready | Recovery complete | Result |
|---|---:|---:|---|
| DB-only, no receipt tree | 86.2 s | not measured | insufficient fixture |
| DB + copied receipt tree | 248.4 s | still scanning | too slow |
| repeat full recovery run | 58.5 s | 484.4 s | still not production-ready |

These timings are not a valid production SLA measurement because a DB-only
copy cannot preserve absolute artifact URI identity. Receipts referencing
production final bundles were rejected and quarantined in the isolated store.
They do, however, show that:

1. socket-ready cannot be equated with recovery complete;
2. full recovery can remain active for minutes;
3. the bounded orphan scanner rebuilds and sorts the full 37,076-file path list
   for every page, making repeated full scans expensive;
4. the benchmark fixture must preserve artifact path identity before accepting
   production latency numbers.

A faithful next benchmark must either:

- run the isolated DB/artifact fixture in a mount namespace that preserves the
  production artifact path; or
- copy the complete 12 GiB run tree and consistently rewrite every URI stored
  in receipts, manifests, Run JSON and FeatureResult JSON.

Do not copy only the DB and receipts for a startup performance gate.

## Production Procedure

1. Confirm no long-running task is active or wait for its safe completion.
2. Record current schema, queue status, active dispatch and artifact health.
3. Stop the owner gracefully; never migrate while it owns the workspace.
4. Copy both `registry.duckdb` and `registry.duckdb.wal` to a same-filesystem
   backup. Verify sizes and hashes.
5. Start the v9 code against an isolated full fixture first:
   - verify schema version 9;
   - verify every old queue row is `feature`;
   - verify `detector_run_requests` exists and is empty;
   - verify Run/Stage/FeatureResult counts and samples;
   - measure socket-ready and recovery-complete separately.
6. Only after the startup gate passes, start the new owner on production.
7. Verify `owner.status`, queue kind counts, old feature Run reads and a
   registered-only Run remaining unexecuted.
8. Roll back by stopping the owner and restoring the pre-v9 DB+WAL backup while
   running the previous code. Artifact files do not need migration rollback.

## Release Gate

Migration is safe on the copied Registry, but production deployment remains
blocked until:

- a faithful full-filesystem benchmark passes;
- socket-ready and recovery-complete limits are explicitly accepted;
- completed recovery state is not unnecessarily rescanned on every restart;
- RUNNING candidates are reconciled and orphan receipts remain detectable;
- a quiesced backup and rollback rehearsal are complete.
