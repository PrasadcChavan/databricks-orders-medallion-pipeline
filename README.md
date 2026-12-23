# Databricks Orders Medallion Pipeline

An incremental data pipeline that ingests order CSV files into Delta Lake tables using the medallion architecture. Raw files land in **bronze**, are cleaned, typed and deduplicated in **silver**, and aggregated into customer-level totals in **gold**.

The pipeline runs automatically as a Databricks Job whenever a new file arrives. It processes only new files, applies updates with Delta `MERGE`, and is safe to rerun.

**Built with:** Databricks (Jobs, Unity Catalog volumes), PySpark, Spark SQL, Delta Lake, GitHub.

## Architecture

**Bronze: `bronze_orders_raw` (append-only)**
- Lists the landing folder and loads only files not yet in bronze, matched by the recorded source file path, so reruns never load a file twice.
- Stores every column as text, exactly as received. Invalid values like `abc` are preserved rather than silently becoming NULL, and the raw data stays available even if the source files are deleted.
- Adds audit columns `_source_file` and `_ingested_at` to every row.

**Silver: `silver_orders_final` (MERGE)**
- Cleans text (trim, consistent capitalisation) and casts types with `try_cast`, so bad values become NULL instead of failing the job.
- Drops rows with no valid amount.
- Keeps only the latest version of each order using `row_number()` over `order_id`, ordered by `_ingested_at`.
- `MERGE`s into the silver table: inserts new orders, and updates existing ones only when the incoming row is newer.

**Gold: `gold_customer_totals` (overwrite)**
- Aggregates silver into one row per customer: total orders, total amount, average amount and last order date.
- Fully recomputed on each run, since it's a small summary; the Delta overwrite is atomic, so readers never see a half-written table.

## Orchestration

- Runs as a Databricks Job with three tasks: `bronze` → `silver` → `gold`. Each task runs only if the previous one succeeds.
- A **file-arrival trigger** on the landing volume starts the job automatically when a new file lands.
- Email notifications on job **start** and **failure**.
- Each task logs what it did in the run output: files loaded or skipped, rows inserted and updated, customers written.

![Job graph](docs/job_graph.png)

![Runs launched by file arrival](docs/file_arrival_runs.png)

## Version control

- Code lives in GitHub, connected to Databricks through a Git folder.
- Changes are made on short-lived feature branches and merged into `main` through pull requests.
- `main` is protected by a ruleset: no direct pushes or force pushes, and pull requests are required.

## Performance notes

- **Small files:** each batch append creates new files; `OPTIMIZE` compacted bronze from 5 files to 1 (about 13 KB to 3 KB) without changing the data.
- **VACUUM:** a dry run confirmed old files are kept for the 7-day retention period, preserving time travel.
- **Data skipping demo:** on a generated 5-million-row table, a one-day filter read **all 50 files** when dates were scattered across files. After grouping rows by date, the same query read **1 file (49 pruned)**, bytes read dropped from 17.9 MB to 256 KB, and the time from 2.1 s to 0.76 s. At scale, liquid clustering or Z-ordering on `order_date` would provide this.
- These tables are tiny, so no clustering is applied in the pipeline itself.

![Data skipping: before and after](docs/data_skipping.png)

## How to run

1. In Databricks, create a **Git folder** from this repository.
2. Create a Unity Catalog volume and upload the files from `sample_data/` to `/Volumes/workspace/default/raw_files/batch_csv_proj1/` (or change the path in `01_bronze`).
3. Create a Job with three notebook tasks: `01_bronze` → `02_silver` → `03_gold`, each depending on the previous one.
4. Optionally, add a **file-arrival trigger** on the landing folder.
5. Run the job and check the tables: `bronze_orders_raw`, `silver_orders_final`, `gold_customer_totals`.

## Repository structure

```
notebooks/     01_bronze, 02_silver, 03_gold
sample_data/   orders_batch1.csv ... orders_batch6.csv
docs/          screenshots
```
