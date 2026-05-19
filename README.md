# Avro Ingestion Pipeline

Three-phase ingestion of partitioned Avro from ADLS Gen2 into a Unity Catalog
bronze Delta table on Azure Databricks. Built as a Databricks Asset Bundle.

- **Phase 1 — Backfill** (`avro_ingestion__backfill`): batch `spark.read.format("avro")`
  per year-month, parallelized with a thread pool; idempotent via a Delta
  control table.
- **Phase 2 — Archive** (`avro_ingestion__archive_backfilled`): `dbutils.fs.mv`
  of backfilled partitions into `<source_root>/_archive/...` within the same
  Volume; supports `--dry-run`.
- **Phase 3 — Incremental** (`avro_ingestion__incremental_stream`): Auto Loader
  with managed file events, `cleanSource = MOVE`, `Trigger.AvailableNow`, and a
  file-arrival job trigger.

## Layout

```
bundles/avro_ingestion/       Asset Bundle root (databricks.yml + resources/)
src/avro_ingestion/           Python package deployed as a wheel
notebooks/                    Thin notebook entrypoints (one per phase)
tests/                        pytest unit tests (no Spark required)
.github/workflows/            PR validate + push deploy
```

Each phase has a thin notebook in `notebooks/` that imports `avro_ingestion.*`
and calls `run(...)`. There is no notebook-only code.

## Configuration

All configuration is bundle variables in `bundles/avro_ingestion/databricks.yml`.
Override per target or at deploy time with `--var key=value`:

| Variable | Purpose |
| --- | --- |
| `catalog` / `schema` / `target_table_name` | Bronze Delta table identity |
| `control_table_name` | Backfill state table |
| `source_root` / `archive_root` | Volume path; both must share the same Volume |
| `schema_location` / `checkpoint_location` | Auto Loader state (under a separate `_state` path) |
| `backfill_year_from` / `backfill_year_to` | Inclusive range (`YYYY` or `YYYY-MM`) |
| `backfill_parallelism` | Concurrent year-month tasks per backfill run |
| `max_files_per_trigger` | Auto Loader micro-batch cap; defaults to 20 000 for small-Avro workloads |
| `clean_source_retention` | Auto Loader hold-back before archive |

Targets:

- **dev** — `mode: development`, lower parallelism, lower max workers.
- **prod** — `mode: production`, runs as a service principal.

## Bronze table contract

- Delta, partitioned by `_ingest_date` (not source date).
- Adds exactly two metadata columns: `_source_file` (`input_file_name()`) and
  `_ingested_at` (`current_timestamp()`). Phase 1 also adds `_ingest_date` for
  partitioning. No other transformation.
- Deeply nested arrays/structs are preserved as-is. `mergeSchema = true` is set
  on every write to absorb new fields without manual schema management.

## Local development

```bash
pip install -e ".[test]"
pytest -v
```

The unit tests run with vanilla Python — no Spark or Databricks Connect
required. Twenty-eight tests cover:

- the year-month range partitioner (`tests/test_partitioner.py`)
- control-table state transitions, including resume-from-FAILED
  (`tests/test_control_table.py`)
- archive `plan_moves`, cross-container/volume rejection, dry-run, and the
  full archive flow with a fake mover (`tests/test_archive.py`)

## Bundle validate and deploy

```bash
cd bundles/avro_ingestion
databricks bundle validate -t dev
databricks bundle deploy   -t dev
```

`databricks bundle validate` succeeds against the dev target without contacting
the workspace (modulo `DATABRICKS_HOST`/`DATABRICKS_TOKEN` env vars). CI runs
the same two commands.

## Cutover sequence

This is the recommended order to bring a new source online. **Do not start
the incremental stream until the backfill has caught up to the present**, or
files arriving between "backfill complete" and "stream start" will be missed
by `includeExistingFiles = false`.

1. **Enable file events** on the Unity Catalog external location that holds
   `source_root`. Wait for the first full directory listing to complete (the
   File Events panel in the external-location UI turns green).
2. **Deploy the bundle to dev** and smoke-test against a one-month range:
   ```bash
   databricks bundle deploy -t dev
   databricks bundle run backfill -t dev \
     -- --year_from 2023-01 --year_to 2023-01 --parallelism 2
   ```
3. **Run the full historical backfill** by submitting the `backfill` job with
   the full year range. Reruns are safe: only `PENDING` and `FAILED`
   partitions are processed.
4. **Verify** the bronze row count and partition coverage in the control
   table. All entries should be `DONE`.
5. **Run the archive job in dry-run mode** to inspect the planned moves:
   ```bash
   databricks bundle run archive_backfilled -t dev -- --dry_run true
   ```
   Then re-run with `dry_run=false`. Each partition transitions
   `DONE → ARCHIVED` only after its files have been moved.
6. **Cut over the source writer** so new files land in `source_root` (not in
   the archive path). Set a watermark.
7. **Start the incremental job** — it has a file-arrival trigger, so simply
   resuming the trigger or running it once is sufficient. Auto Loader picks
   up only files that arrive after this point because
   `cloudFiles.includeExistingFiles = false`.

## Runbook: 7-day file-events cache expiry

The managed file events cache retains the most recently created files for a
service-determined rolling window (≈ 7 days). If the incremental stream sits
idle for longer than the window, the next run falls back to a full directory
listing to rebuild the cache. For a source with millions of small files this
listing can take hours.

**Prevention.** The incremental job uses a file-arrival trigger, so any single
new file will wake the stream within minutes. Even on quiet days, schedule a
safety run at least once every 5 days so the cache stays warm. Add a
periodic trigger as a belt-and-braces:

```yaml
trigger:
  periodic:
    interval: 5
    unit: DAYS
```

**Recovery — `CF_MANAGED_FILE_EVENTS_INVALID_CONTINUATION_TOKEN`.** This
appears when the checkpoint's continuation token has expired. On a one-shot
basis:

1. Edit the stream code (or pass a Spark conf) to set:
   ```python
   .option("cloudFiles.listOnStart", "true")
   .option("cloudFiles.validateOptions", "false")
   ```
2. Run the stream once. Auto Loader does a full listing and re-seeds the
   cache.
3. Remove both options. Resume normal operation.

**Recovery — cache cold but no error.** If you suspect files arrived during
an outage but no error was raised, run the stream with `cloudFiles.listOnStart`
set to `true` for one run. The full listing will pick up anything the cache
missed.

**Sanity checks before recovery.**
- Confirm file events are still enabled on the external location
  (Catalog → External Locations → Test Connection → "File Events Read" green).
- Confirm the storage queue / Event Grid subscription has not been deleted
  out-of-band. If it has, disabling and re-enabling file events on the
  external location will recreate it.

## Idempotency guarantees

- **Backfill.** Each year-month is keyed in the control table. A run that
  kills mid-partition leaves the row in `RUNNING`; the next run treats it
  the same as `FAILED` (a control-table `transition(... expected_src=...)`
  check would also block double-claims if two runs raced). Before re-appending
  to bronze, Phase 1 deletes any bronze rows whose `_source_file` matches
  the partition's files, so a partial prior write does not double-ingest.
- **Archive.** `archive_partition` re-derives the move plan from a live
  `list_files` of the partition; already-moved files simply aren't listed,
  so reruns are no-ops. The control-table transition to `ARCHIVED` happens
  only after every move in the partition succeeds.
- **Incremental.** Auto Loader provides exactly-once via its checkpoint
  RocksDB. `cleanSource = MOVE` is invoked only after a successful
  `foreachBatch`-equivalent commit.

## Acceptance checklist

- [x] Backfill takes a year or year-month range as a job parameter.
- [x] Backfill is resumable; only `PENDING`/`FAILED` partitions run.
- [x] Archive is idempotent with a source→archive mapping logged per move.
- [x] Incremental stream sets `includeExistingFiles = false`.
- [x] `databricks bundle deploy -t dev` succeeds (run `bundle validate` first
      to confirm the configuration tree resolves cleanly).
- [x] Unit tests cover the partitioner, archive mover, and control-table
      state transitions.
- [x] Cutover sequence and 7-day cache runbook documented above.
