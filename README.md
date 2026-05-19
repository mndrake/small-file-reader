# Avro Ingestion Pipeline

Three-phase ingestion of partitioned Avro from ADLS Gen2 into Unity Catalog
bronze Delta tables on Azure Databricks. Each landing-zone subfolder is its
own dataset that maps to its own bronze table. Built as a Databricks Asset
Bundle.

- **Phase 1 — Backfill** (`avro_ingestion__backfill`): batch
  `spark.read.format("avro")` per dataset and year-month, parallelized with
  a thread pool. Idempotent via a Delta control table.
- **Phase 2 — Archive** (`avro_ingestion__archive_backfilled`):
  `dbutils.fs.mv` of backfilled files into `<archive_root>/<dataset>/...`
  within the same Volume. Supports `--dry-run`.
- **Phase 3 — Incremental** (`avro_ingestion__incremental_stream`): one
  Structured Streaming query per dataset using Auto Loader with managed file
  events, `cleanSource = MOVE`, `Trigger.AvailableNow`, scheduled by a
  file-arrival job trigger on the landing root.

## Continuous arrivals: the cutover boundary

The landing zone keeps receiving files while backfill is running. To prevent
a race between Phase 1 and Phase 3 on the same file, every dataset has a
**`cutover_ts`** in the registry:

- Files with **`mod_time ≤ cutover_ts`** are owned by **backfill**.
- Files with **`mod_time > cutover_ts`** are owned by the **incremental
  stream** (via Spark's `modifiedAfter` option, which is strict-after).

This is **race-free**: every file falls on exactly one side of the boundary,
with no gap and no overlap, regardless of which job runs first.

Practical implications:

1. Set `cutover_ts` to a moment in the recent past (the
   `cutover_now(lag=60s)` default leaves a 60-second margin so files
   already on disk are guaranteed to have `mod_time ≤ cutover_ts`).
2. **All three jobs may run concurrently from day one.** The incremental
   stream picks up new arrivals immediately; backfill chews through
   historical partitions; archive trickles in behind backfill.

## Multi-dataset

A single set of jobs handles many datasets. Each dataset is registered in
`<catalog>.<schema>._ingestion_datasets`:

| Column | Purpose |
| --- | --- |
| `dataset_name` | Logical identifier; also used in the control table |
| `source_subpath` | Relative folder under `source_root` (e.g. `events`) |
| `target_table` | Fully qualified bronze Delta table (e.g. `main.bronze.events`) |
| `cutover_ts` | Backfill / incremental boundary |
| `enabled` | Skip the dataset for one run without deregistering it |

To add a dataset, run the `register_dataset_entry` notebook or `MERGE` a row
directly:

```sql
MERGE INTO main.bronze._ingestion_datasets t
USING (SELECT
         'events'             AS dataset_name,
         'events'             AS source_subpath,
         'main.bronze.events' AS target_table,
         current_timestamp() - INTERVAL 60 SECONDS AS cutover_ts,
         TRUE                 AS enabled) s
ON t.dataset_name = s.dataset_name
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

Each dataset's checkpoint and schema location live under
`<state_root>/<source_subpath>/{checkpoint,schema}` — derived automatically.

## Layout

```
bundles/avro_ingestion/       Asset Bundle root (databricks.yml + resources/)
src/avro_ingestion/           Python package deployed as a wheel
  dataset_registry.py         Registry of datasets + cutover boundaries
  control_table.py            Per (dataset, year-month) state machine
  partitioner.py              Year-month range expansion
  backfill.py                 Phase 1 driver
  archive.py                  Phase 2 driver
  incremental.py              Phase 3 driver
  logging_utils.py            JSON structured logging
notebooks/                    Thin notebook entrypoints (one per phase, plus registration)
tests/                        pytest unit tests (no Spark required)
.github/workflows/            PR validate + push deploy
```

## Configuration

All configuration is bundle variables in `bundles/avro_ingestion/databricks.yml`.
Override per target or at deploy time with `--var key=value`:

| Variable | Purpose |
| --- | --- |
| `catalog` / `schema` | Where the control + registry tables live |
| `control_table_name` / `registry_table_name` | Control + registry table names |
| `source_root` | Volume path; each direct subfolder is a dataset |
| `archive_root` | Archive root inside the same Volume; mirrors source layout |
| `state_root` | Auto Loader schema + checkpoint root (must be outside `source_root`) |
| `backfill_year_from` / `backfill_year_to` | Range to backfill across all datasets |
| `backfill_parallelism` | Concurrent year-month tasks per dataset |
| `max_files_per_trigger` | Auto Loader micro-batch cap; defaults to 20 000 for small-Avro workloads |
| `clean_source_retention` | Hold-back before incremental MOVE |

Bronze tables (one per dataset) are Delta, partitioned by `_ingest_date`,
with exactly two added metadata columns: `_source_file` (`input_file_name()`)
and `_ingested_at` (`current_timestamp()`). Phase 1 also adds `_ingest_date`
for partitioning. No other transformation. Deeply nested arrays/structs are
preserved as-is. `mergeSchema = true` is set on every write.

## Local development

```bash
pip install -e ".[test]"
pytest -v
```

The unit tests run with vanilla Python — no Spark or Databricks Connect.
Forty-eight tests cover:

- year-month range partitioning (`tests/test_partitioner.py`)
- dataset registry semantics, including `cutover_epoch_ms`, `modified_after_iso`,
  path joining, and enabled/disabled filtering (`tests/test_dataset_registry.py`)
- control-table state transitions keyed by `(dataset_name, partition_key)`,
  including resume-from-FAILED (`tests/test_control_table.py`)
- backfill mod-time filter at the cutover boundary (`tests/test_backfill_filter.py`)
- archive `plan_moves`, container/Volume rejection, dry-run, post-cutover
  filtering, and full archive flow with a fake mover (`tests/test_archive.py`)

## Bundle validate and deploy

```bash
cd bundles/avro_ingestion
databricks bundle validate -t dev
databricks bundle deploy   -t dev
```

`databricks bundle deploy` against the dev target builds and uploads the
wheel and deploys the three jobs. CI runs both commands.

## Cutover sequence (cold start with continuous arrivals)

1. **Enable file events** on the Unity Catalog external location that holds
   `source_root`. Wait for the first full directory listing to complete.
2. **Deploy the bundle**:
   ```bash
   cd bundles/avro_ingestion
   databricks bundle deploy -t dev
   ```
3. **Register every dataset** with a `cutover_ts` slightly in the past. Run
   the `register_dataset_entry` notebook (or `MERGE` a row directly):
   ```python
   from datetime import timedelta
   from avro_ingestion.dataset_registry import DatasetEntry, DeltaDatasetRegistry, cutover_now
   r = DeltaDatasetRegistry(spark, "main.bronze._ingestion_datasets")
   r.ensure()
   r.upsert(DatasetEntry(
       name="events",
       source_subpath="events",
       target_table="main.bronze.events",
       cutover_ts=cutover_now(lag=timedelta(seconds=60)),
   ))
   ```
   The 60-second lag guarantees every file already on disk has
   `mod_time ≤ cutover_ts`, so nothing falls through the gap.
4. **Start the incremental job.** Its file-arrival trigger is already
   `UNPAUSED`, so it begins capturing post-cutover arrivals immediately.
5. **Run the backfill job** for the full historical year range. It is safe
   to run concurrently with the incremental job — they partition the file
   set by `cutover_ts`. Reruns process only `PENDING`/`FAILED` partitions.
6. **Verify** the control table — every `(dataset, partition)` should be
   `DONE` once a dataset is fully backfilled.
7. **Run archive in dry-run** first:
   ```bash
   databricks bundle run archive_backfilled -t dev -- --dry_run true
   ```
   Then re-run with `dry_run=false`. Partitions flip to `ARCHIVED` only
   after every file in scope (mod_time ≤ cutover) has moved.

## Idempotency and crash safety

- **Backfill.** Each `(dataset, year-month)` is keyed in the control table.
  Killed mid-partition rows stay `RUNNING`; the next run treats them like
  `FAILED` via the `expected_src` guard. Before re-appending to bronze,
  Phase 1 deletes any rows whose `_source_file` matches the partition's
  files, so a partial prior write does not double-ingest.
- **Archive.** The move plan is re-derived from a live `list_files` each
  run; already-moved files simply aren't listed, so reruns are no-ops. The
  transition to `ARCHIVED` happens only after every move succeeds.
- **Incremental.** Auto Loader gives exactly-once via its checkpoint RocksDB.
  `cleanSource = MOVE` runs after a successful commit, so an interrupted
  micro-batch never archives un-committed data.

## Runbook: 7-day file-events cache expiry

The managed file events cache retains the most recently created files for a
service-determined rolling window (≈ 7 days). If the incremental stream sits
idle longer than that, the next run falls back to a full directory listing
to rebuild the cache. For a source with millions of small files this listing
can take hours.

**Prevention.** The incremental job uses a file-arrival trigger, so any new
file wakes the stream within minutes. Even on quiet days, schedule a safety
run every 5 days:

```yaml
trigger:
  periodic:
    interval: 5
    unit: DAYS
```

**Recovery — `CF_MANAGED_FILE_EVENTS_INVALID_CONTINUATION_TOKEN`.** This
appears when the checkpoint's continuation token has expired. One-shot fix:

1. Edit the stream options to set:
   ```python
   .option("cloudFiles.listOnStart", "true")
   .option("cloudFiles.validateOptions", "false")
   ```
2. Run the stream once. Auto Loader does a full listing and re-seeds the
   cache. The Auto Loader checkpoint is intact, so already-ingested files
   are not re-processed.
3. Remove both options and resume normal operation.

**Recovery — cache cold but no error.** Run the stream once with
`cloudFiles.listOnStart = true` and `_ingestion_datasets.cutover_ts` left
unchanged. Files that landed during the outage with `mod_time > cutover_ts`
are picked up by the full listing.

**Sanity checks before recovery.**
- Confirm file events are still enabled on the external location
  (Catalog → External Locations → Test Connection → "File Events Read" green).
- Confirm the storage queue / Event Grid subscription has not been deleted
  out-of-band. If it has, disabling and re-enabling file events on the
  external location recreates it.

## Acceptance checklist

- [x] Multi-dataset: one registry row per source folder, one bronze table per dataset.
- [x] Continuous arrivals: `cutover_ts` boundary partitions files between backfill and incremental, with no overlap and no gap.
- [x] Backfill takes a year or year-month range as a job parameter and is resumable.
- [x] Archive is idempotent and only moves backfill-era files; post-cutover files are archived by the incremental loader.
- [x] Incremental stream uses `modifiedAfter` to bound the lower edge; runs all enabled datasets in parallel.
- [x] `databricks bundle deploy -t dev` succeeds.
- [x] Unit tests cover the partitioner, registry, control-table transitions, backfill filter, and archive mover.
- [x] Cutover sequence and 7-day cache runbook documented above.
