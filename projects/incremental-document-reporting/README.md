# Incremental Document Reporting Pipeline

Portfolio code sample by Papiya Ghosh.

This pipeline loads synthetic daily document counts from nested JSON and produces a reporting view by region and document type. A source can correct an older reporting date, repeat a record, or replay an entire batch. The reporting table keeps one current record for each issuer, document type, and date.

## Run the demo

Use Python 3.10 or newer with SQLite 3.25 or newer. The project uses the Python standard library.

```bash
python pipeline.py demo
```

The command loads the initial file, applies the correction file, then replays it in a temporary database. It prints the counters for each run and the final reporting rows.

| Run | Received | Exact duplicates | Older revisions in batch | Inserted | Updated | Stale | Unchanged |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Initial load | 5 | 1 | 1 | 3 | 0 | 0 | 0 |
| Correction | 3 | 0 | 0 | 1 | 1 | 1 | 0 |
| Retry of correction | 3 | 0 | 0 | 0 | 0 | 1 | 2 |

The final North academic count is **27 documents across two issuers**. The replay leaves the reporting rows and totals unchanged while recording a new audit entry.

## Run the pipeline with a persistent database

```bash
python pipeline.py load data/initial.json --db build/reporting.sqlite3
python pipeline.py load data/correction.json --db build/reporting.sqlite3
python pipeline.py load data/correction.json --db build/reporting.sqlite3
python pipeline.py report --db build/reporting.sqlite3
python pipeline.py audit --db build/reporting.sqlite3
```

The first load creates the database. Use the `demo` command for a fresh demonstration each time.

## Pipeline design

```mermaid
flowchart TD
    Input["Nested JSON batches"] --> Validate["Validate and flatten"]
    Validate --> Stage["Stage unique source revisions"]
    Validate --> Reject["Reject invalid batch"]
    Stage --> Commit["Merge and audit in one transaction"]
    Commit --> Reporting["Daily region totals"]
    Commit --> Audit["Committed run metrics"]
```

- **Business key** — An issuer, document type, and reporting date identify one count. The source supplies an increasing positive revision for changes to that key. Counts are nonnegative integers, and dates use `YYYY-MM-DD`.
- **Deduplication** — Python collapses identical revisions and rejects different payloads for the same revision within a batch. SQL uses `ROW_NUMBER()` to select the highest staged revision per key.
- **Incremental load** — The upsert inserts new keys and replaces existing values when the source revision is higher. Older revisions and identical replays leave the target row unchanged. A staged payload that conflicts with the current target revision aborts the batch.
- **Audit** — Each committed run records the source filename, file fingerprint, timestamp, and reconciled row counts. One SQLite transaction commits the fact changes and the audit row. An invalid batch exits with an error and leaves existing reporting rows intact.

## Source and examples

| Path | Purpose |
| --- | --- |
| [pipeline.py](pipeline.py) | Command-line runner, JSON validation, and transaction handling |
| [sql/schema.sql](sql/schema.sql) | Target table, audit table, and reporting view |
| [sql/stage.sql](sql/stage.sql) and [sql/merge.sql](sql/merge.sql) | Latest-revision selection and conditional upsert |
| [data/initial.json](data/initial.json) and [data/correction.json](data/correction.json) | Synthetic input that exercises deduplication, late corrections, and retries |
| [tests/test_pipeline.py](tests/test_pipeline.py) | Checks for replay safety, conflict rollback, invalid dates, and concurrent delivery |

## Verify the behavior

```bash
python -m unittest discover -s tests -v
```

## Applying the design in Microsoft Fabric

Land the original API responses in the Lakehouse, flatten and validate the nested arrays with PySpark, then merge into a Delta table using the same business key and revision condition. Keep the file fingerprint, target commit version, and row counts in the run log so a rerun can reconcile a completed merge. Publish the region totals through a reporting view for Power BI.
