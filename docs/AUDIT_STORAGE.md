# Step 03–05 audit storage

Newly computed Step 03–05 results persist **exception-only audits**, identified by
`policy: exceptions_v1` in the Parquet schema metadata key
`quantsage.audit.storage`. Feature values remain complete. Existing dense audits
and cached results remain readable and are not rewritten or deleted.

An audit row is retained for any of these conditions:

- An invalid reason or false/unknown `is_valid`.
- Incomplete window coverage (`n_valid < n_total`).
- A row-specific source quality flag, window warning or backend warning.
- A source gap event ID or gap evidence record ID, even with a finite value.

`METRIC:<name>` is metric identity rather than a warning. Source quality flags
shared by every input audit row are recorded once in file metadata; they still
apply to the entire covered result, including omitted rows. Other source flags
remain on their exception rows. Constant metric/backend identity, parameters,
units, dependency masks and provenance are also retained in metadata when present.

The metadata records `covered_row_count`, `exception_row_count`,
`omitted_row_count` and `shared_source_quality_flags`. The column schemas remain
compatible with the existing validators. A zero-exception result still has a
schema-valid empty audit artifact and its hash/manifest. A missing or corrupt
audit is an error, never evidence that all values were normal. A missing row in
an explicitly sparse audit means no row-specific exception; global warnings
still apply. Audit coverage metadata does not establish historical availability.

Filtering happens only when publishing artifacts, after feature computation and
quality summaries. In-memory operator audits remain dense. Step 05 joins parent
gap evidence by time and works with either layout. Step 06/07 already read quality
events rather than requiring an audit row for each value. Exception rows retain
their original fields; normal rows no longer retain per-row diagnostics such as
backend elapsed time, endpoint ages or raw record IDs.

New audits additionally use Zstd level 3, delta encoding for timestamps, raw row
offsets and source record IDs, and byte-stream split for floating fields. These
encoding choices do not change the retained values or their precision.

## Measurement — 2026-11-11

Read all 1,852 existing audit payloads under
`artifacts/research/artifacts/runs`, filtered and encoded them in memory, and
read every encoded table back to verify equality and metadata. Old payloads and
registered hashes were unchanged. These sizes are a replay measurement, not
space already reclaimed and not a prediction for every future dataset.

| Stage | Files | Covered rows | Exception rows | Existing bytes | New encoded bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| 03 | 1,043 | 10,971,153 | 239,822 | 480,088,081 | 11,797,778 |
| 04 | 544 | 5,769,048 | 5,597,847 | 87,820,239 | 14,890,976 |
| 05 | 265 | 223,391 | 177,233 | 5,846,129 | 4,127,358 |
| Total | 1,852 | 16,963,592 | 6,014,902 | 573,754,449 | 30,816,112 |

For this existing corpus, audit payloads would shrink from **547.2 MiB to
29.4 MiB (94.6%)**. This excludes unchanged artifact manifests, receipts and
registry storage. Stage 04/05 have many exceptional windows, so sparse row counts
remain high; compact encoding also contributes to their reduction.

Old cached artifacts keep their original storage layout. Reclaiming their disk
space requires a separate migration/retention operation that preserves reference
integrity; this change does not mutate immutable historical artifacts.

## Verification

- Focused Step 03–07, execution, query and storage regression run: 192 passed.
- Final storage suite after adding dense/sparse detector event equivalence:
  `python -m pytest -q tests/test_audit_storage.py` — 16 passed (overlaps the
  focused run; includes two additional event-reader cases).
- Ruff passed for the storage helper, execution integration and changed tests;
  `git diff --check` passed.

Two publication assertions previously required normal rows in audit files. They
now assert omitted normal rows and retained file-level provenance/units; the
existing numerical, query, cache and artifact verification assertions remain.
