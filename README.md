<img src="https://d1r5llqwmkrl74.cloudfront.net/notebooks/fsi/fs-lakehouse-logo-transparent.png" width="600px">
# Teradata → Databricks Incremental ELT Accelerator
 
[![Databricks](https://img.shields.io/badge/Databricks-Solution%20Accelerator-FF3621)](https://marketplace.databricks.com)
[![DBR](https://img.shields.io/badge/DBR-14.3%20LTS%2B-blue)](https://docs.databricks.com/release-notes/runtime/14.3.html)
[![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-Supported-green)](https://docs.databricks.com/data-governance/unity-catalog/index.html)
[![Python](https://img.shields.io/badge/Python-3.10%2B-yellow)](https://www.python.org)
[![License](https://img.shields.io/badge/License-Databricks-orange)](https://databricks.com/db-license-source)
 
---
 
## Overview
 
The **Teradata → Databricks Incremental ELT Accelerator** extends the data migration foundation with **intelligent load-mode selection** — automatically choosing between a **Full Load** (complete table reload) and an **Incremental Load** (watermark-based MERGE) for every table on every run.
 
This accelerator is purpose-built for organizations that need **ongoing, production-grade data synchronization** — not just a one-time migration. Once the initial full load is complete, subsequent runs pull only the rows that have changed since the last successful execution, executing a `MERGE INTO` statement in Databricks to insert new rows and update existing ones. Tables that have not changed since the watermark return in seconds.
 
| Capability | Details |
|---|---|
| **Smart load mode resolution** | Automatically chooses FULL or INCREMENTAL per table per run |
| **Watermark-based extraction** | Filters Teradata using `RUN_START` of the last successful run |
| **MERGE INTO support** | Inserts new rows and updates changed rows atomically in Delta Lake |
| **Zero-row short-circuit** | If no new data exists, skips ingest/recon and succeeds gracefully |
| **Force-full override** | `--force-full TABLE` flag overrides mode for any table |
| **Target table existence check** | Auto-downgrades to FULL if the Databricks target table was dropped |
| **Per-table isolation** | A failure in one table never blocks the next |
| **Full audit trail** | `pipeline_control.csv` records `LOAD_MODE`, `ROWS_INSERTED`, `ROWS_UPDATED` per run |
 
---
 
## Architecture
 
```
Teradata                    Accelerator Modules                         Databricks Delta Lake
────────────    ──────────────────────────────────────────────────    ─────────────────────────
Source Tables ──► 1. PREFLIGHT          (connectivity checks)
                  2. LOAD MODE RESOLVE  (FULL or INCREMENTAL per table)
                  3. SCHEMA SYNC        (capture column definitions) ──► schema_registry.json
                  4. EXTRACT            (full table OR watermark WHERE clause) ──► Parquet
                  5. S3 UPLOAD          (Parquet → S3 staging)
                  ├── FULL path:
                  │   6a. DDL            (CREATE TABLE IF NOT EXISTS)
                  │   7a. INGEST         (TRUNCATE + COPY INTO)
                  └── INCREMENTAL path:
                      6b. DDL            (SKIPPED — table already exists)
                      7b. INGEST         (MERGE INTO via staging table)
                  8. RECONCILIATION     (row counts, checksums)       ◄── verify match
                  9. ALERTS             (Mailgun email per table)
                 10. CONTROL FILE       (audit trail → S3)            ──► pipeline_control.csv
```
 
---
 
## Prerequisites
 
Before running the accelerator, ensure the following are in place:
 
| Requirement | Details |
|---|---|
| **Databricks Runtime** | 14.3 LTS or above |
| **Unity Catalog** | Recommended (Hive Metastore also supported) |
| **AWS S3** | Existing bucket for staging Parquet files and storing the control file |
| **Mailgun** | API key and verified sending domain for email alerts |
| **Watermark columns** | Teradata source tables must have `TIMESTAMP` or `DATE` columns that change on insert/update |
| **Primary key columns** | Required for `MERGE INTO` — must uniquely identify each row |
 
---
 
## Installation & Setup
 
### Step 1 — Configure INI Files
 
Open the `datapipeline.dist/config/` folder and fill in your credentials and settings in each `.ini` file. Also configure the tables you want to migrate in `datapipeline.dist/metadata/pipeline_jobs.ini`.
 
```
datapipeline.dist/
├── config/
│   ├── alerts.ini           ← Mailgun API key, from/to addresses
│   ├── databricks.ini       ← Workspace URL, warehouse path, catalog, schema
│   ├── s3.ini               ← S3 bucket, region, credentials
│   ├── sources.ini          ← Teradata connection details & active source
│   └── paths.ini            ← Output paths for logs, artifacts, control file
└── metadata/
    ├── pipeline_jobs.ini    ← Tables, LOAD_TYPE, WATERMARK_COLUMNS, PRIMARY_KEYS
    └── type_mapping.ini     ← Teradata → Databricks data type mappings
```
 
Refer to the [Configuration Reference](#configuration-reference) section below for details on each setting.
 
> **Security note:** Never store passwords or tokens directly in INI files. Use environment variables instead — the pipeline reads credentials from `TERADATA_PASSWORD`, `DATABRICKS_TOKEN`, `AWS_ACCESS_KEY_ID`, and `AWS_SECRET_ACCESS_KEY` automatically.
 
---
 
### Step 2 — Run the Application
 
```bash
.\datapipeline.dist\datapipeline.exe
```
 
#### Optional flags
 
```bash
# Force a specific table to do a full reload this run
.\datapipeline.dist\datapipeline.exe --force-full orders
 
# Force multiple tables to full reload
.\datapipeline.dist\datapipeline.exe --force-full orders --force-full customers
 
# Verify connectivity only — no data is moved
.\datapipeline.dist\datapipeline.exe --test-connection
 
# Run preflight checks only
.\datapipeline.dist\datapipeline.exe --preflight-only
```
 
---
 
## Configuration Reference
 
### `config/sources.ini`
 
Defines the Teradata connection details and which source/deployment to use.
 
```ini
[sources]
active_source = teradata
active_deployment = cloud
 
[SOURCE.TERADATA.CLOUD]
host = your-teradata-host.company.com
username = your_username
# Do not store passwords in files. Use env var TERADATA_PASSWORD instead.
password =
```
 
---
 
### `config/databricks.ini`
 
Defines your Databricks workspace connection and target schema.
 
```ini
[databricks]
host           = https://your-workspace.cloud.databricks.com
http_path      = /sql/1.0/warehouses/your_warehouse_id
# Leave empty to use environment variable DATABRICKS_TOKEN
access_token   =
catalog        = main
target_schema  = elt_target
ddl_enabled    = true
ingest_enabled = true
```
 
---
 
### `config/s3.ini`
 
Defines the S3 bucket used for Parquet staging and audit file storage.
 
```ini
[s3]
enabled               = true
bucket                = your-migration-bucket
prefix                = teradata/extract
region                = us-east-1
# Prefer IAM role / default credential chain; if needed use env vars:
# AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY
aws_access_key_id     =
aws_secret_access_key =
control_prefix        = teradata/control
```
 
---
 
### `config/alerts.ini`
 
Configures Mailgun email alerts.
 
```ini
[mailgun]
api_key        = your-mailgun-api-key
sending_domain = mg.yourcompany.com
from_address   = pipeline@mg.yourcompany.com
to_address     = your-team@yourcompany.com
```
 
---
 
### `metadata/pipeline_jobs.ini`
 
Lists the tables to migrate along with their load type, watermark columns, and primary keys.
 
```ini
[SCHEMA]
erp_db
 
[TABLENAMES]
customers
orders
products
 
[LOAD_TYPE]
customers = INCREMENTAL
orders    = INCREMENTAL
products  = FULL              ← Always full reload
 
[WATERMARK_COLUMNS]
customers = updated_at
orders    = created_at, updated_at   ← OR logic — either column triggers extract
 
[PRIMARY_KEYS]
customers = customer_id
orders    = order_id
```
 
> **Rules:**
> - Every `INCREMENTAL` table must have entries in both `WATERMARK_COLUMNS` and `PRIMARY_KEYS`
> - Watermark columns must be `TIMESTAMP` or `DATE` columns updated on every insert/update
> - Primary key columns must uniquely identify each row (used in the `MERGE ON` clause)
 
---
 
## Load Mode Decision Logic
 
```
Is table configured as INCREMENTAL in pipeline_jobs.ini?
  └── No  → FULL load
  └── Yes → Is --force-full flag set for this table?
               └── Yes → FULL load (CLI override)
               └── No  → Does a prior SUCCESS run exist in pipeline_control.csv?
                            └── No  → FULL load (first run ever)
                            └── Yes → Does the Databricks target table still exist?
                                        └── No  → FULL load (table was dropped — auto-recover)
                                        └── Yes → INCREMENTAL load
                                                  (watermark = RUN_START of last SUCCESS)
```
 
The watermark drives a `WHERE` clause injected at extraction time:
 
```sql
-- Single watermark column
WHERE updated_at > CAST('2026-04-19 05:49:23' AS TIMESTAMP)
 
-- Two watermark columns (OR logic — either column triggers extraction)
WHERE (created_at > CAST('2026-04-19 05:49:23' AS TIMESTAMP)
    OR updated_at > CAST('2026-04-19 05:49:23' AS TIMESTAMP))
```
 
> All timestamps are stored and compared in **UTC** throughout the pipeline.
 
---
 
## Pipeline Flow
 
```
  datapipeline.exe
        │
        ▼
  ┌─────────────────────┐
  │   Load Configuration │
  └──────────┬──────────┘
             │
             ▼
       Config valid?
       ├── No  ──► EXIT 2: Config Error
       └── Yes
             │
             ▼
  ┌──────────────────────┐
  │  Run Preflight Checks │
  └──────────┬───────────┘
             │
             ▼
       Preflight OK?
       ├── No  ──► EXIT 3: Preflight Failed
       └── Yes
             │
             ▼
  ┌───────────────────────────────────────────────┐
  │  Download pipeline_control.csv from S3         │
  │  List Databricks tables (1 lightweight query)  │
  │  Resolve FULL / INCREMENTAL per table          │
  └──────────┬────────────────────────────────────┘
             │
             ▼
  ┌──────────────────────┐
  │  Connect to Teradata  │
  └──────────┬───────────┘
             │
             ▼
       Connected?
       ├── No  ──► EXIT 4: Connection Failed
       └── Yes
             │
             ▼
  ┌──────────────────────────────────────┐
  │  Schema Sync                          │
  │  Read column definitions + incr config│
  └──────────┬───────────────────────────┘
             │
             ▼
  ┌────────────────────────────────────────────────────────────────────────┐
  │                     PER-TABLE PIPELINE LOOP                             │
  │  (each table isolated — one failure never blocks others)               │
  │                                                                        │
  │   Load mode = INCREMENTAL?                                             │
  │   ├── Yes ──► Build WHERE wm_col > 'last_success_run_start'            │
  │   └── No  ──► Full SELECT * (no WHERE clause)                          │
  │          │                                                             │
  │          ▼                                                             │
  │   ┌─────────────────────────────────────────────────────────────┐      │
  │   │  EXTRACT: Teradata → local Parquet file                     │      │
  │   └──────────────────────┬──────────────────────────────────────┘      │
  │                    Extract OK?                                         │
  │                    ├── No  ──► FAILED · Send Alert Email                │
  │                    └── Yes                                             │
  │                          │                                             │
  │                          ▼                                             │
  │   Incremental AND 0 rows extracted?                                    │
  │   ├── Yes ──► ZERO-ROW SHORT-CIRCUIT                                   │
  │   │           Skip S3 · DDL · Ingest · Recon                          │
  │   │           Record SUCCESS · Send "no new data" email                │
  │   └── No                                                              │
  │          │                                                             │
  │          ▼                                                             │
  │   ┌─────────────────────────────────────────────────────────────┐      │
  │   │  S3 UPLOAD: Parquet → S3 staging bucket                     │      │
  │   └──────────────────────┬──────────────────────────────────────┘      │
  │                          ▼                                             │
  │   Load mode FULL?                                                      │
  │   ├── Yes ──► DDL: CREATE TABLE IF NOT EXISTS                          │
  │   └── No  ──► SKIP DDL (table already exists for MERGE)                │
  │          │                                                             │
  │          ▼                                                             │
  │   ┌─────────────────────────────────────────────────────────────┐      │
  │   │  INGEST                                                      │      │
  │   │  FULL mode ──► TRUNCATE TABLE + COPY INTO from S3           │      │
  │   │  INCR mode ──► MERGE INTO via staging table                 │      │
  │   │               (INSERT new rows · UPDATE changed rows)       │      │
  │   └──────────────────────┬──────────────────────────────────────┘      │
  │                          ▼                                             │
  │   ┌─────────────────────────────────────────────────────────────┐      │
  │   │  RECONCILIATION                                              │      │
  │   │  Source row count vs Target row count                       │      │
  │   │  Rows inserted / updated stamped to control CSV             │      │
  │   └──────────────────────┬──────────────────────────────────────┘      │
  │                    Recon PASS?                                         │
  │                    ├── No  ──► FAILED · Send Alert Email                │
  │                    └── Yes ──► SUCCESS · Send Alert Email               │
  │                                                                        │
  │   ◄──────────────── Repeat for next table ───────────────────────────  │
  └────────────────────────────────────────────────────────────────────────┘
             │
             ▼
  ┌────────────────────────────────────┐
  │  Upload pipeline_control.csv to S3 │
  └──────────┬─────────────────────────┘
             │
             ▼
       Overall result?
       ├── All SUCCESS  ──► EXIT 0 ✓
       ├── Some FAILED  ──► EXIT 8  (partial)
       └── All FAILED   ──► EXIT 5
```
 
---
 
## Exit Codes
 
| Code | Meaning |
|---|---|
| `0` | All tables succeeded (FULL or INCREMENTAL) |
| `2` | Configuration error — check your INI files |
| `3` | Preflight failed — connectivity or path issue |
| `4` | Teradata connection failed |
| `5` | All tables failed |
| `8` | Partial success — at least one table failed |
 
---
 
## Artifacts & Outputs
 
After each run, the following outputs are generated automatically under `datapipeline.dist/`:
 
```
artifacts/
├── pipeline_control.csv       ← Full audit trail (also synced to S3)
├── logs/                      ← One log file per run
└── output/
    ├── extract/               ← Parquet files per table per run
    ├── recon/                 ← Reconciliation JSON files per table per run
    └── schema/                ← schema_registry.json
```
 
### Audit Trail — `pipeline_control.csv`
 
Every table run produces one row. Incremental runs include additional columns:
 
| Column | Description |
|---|---|
| `RUN_ID` | Unique auto-incrementing identifier per table run |
| `SOURCE_SCHEMA_NAME` | Teradata source schema/database |
| `SOURCE_OBJECT_NAME` | Source table name |
| `TARGET_DATABASE_NAME` | Databricks catalog |
| `TARGET_SCHEMA_NAME` | Databricks schema |
| `TARGET_TABLE_NAME` | Databricks table name |
| `STATUS` | `SUCCESS`, `FAILED`, or `STARTED` |
| `LOAD_MODE` | `FULL` or `INCREMENTAL` — what actually ran |
| `RUN_START` / `RUN_END` | UTC timestamps |
| `DURATION_IN_SEC` | Wall-clock duration |
| `SOURCE_ROW_COUNT` | Rows read from Teradata |
| `TARGET_ROW_COUNT` | Rows in Databricks after load |
| `ROWS_INSERTED` | New rows added in this incremental run |
| `ROWS_UPDATED` | Existing rows updated in this incremental run |
| `RECON_COMPARE_STATUS` | `PASS` or `FAIL` |
| `ERROR_MESSAGE` | Failure reason if applicable |
 
### Reconciliation Output Sample
 
```json
{
  "run_id": 5,
  "table": "orders",
  "status": "PASS",
  "load_mode": "INCREMENTAL",
  "watermark": "2026-04-19 05:49:23",
  "rows_extracted": 847,
  "rows_inserted": 847,
  "rows_updated": 23,
  "source_col_count": 18,
  "target_col_count": 18
}
```
 
---
 
## Email Alerts
 
### Success — Incremental
```
Subject: [PASS] Data pipeline | run 5 | orders
 
Table        : orders
Run ID       : 5
Status       : SUCCESS
Load Mode    : INCREMENTAL
Watermark    : 2026-04-19 05:49:23
Rows Inserted: 847
Rows Updated : 23
Recon Result : PASS
```
 
### Zero-Row Incremental
```
Subject: [PASS] Data pipeline | run 6 | orders
 
Status       : SUCCESS
Load Mode    : INCREMENTAL
Rows Inserted: 0
Rows Updated : 0
Note         : No new data since watermark — 0 rows extracted
```
 
### Failure
```
Subject: [FAILURE] Data pipeline | run 7 | orders
 
Status       : FAILED
Phase Failed : Ingestion
Error        : MERGE INTO failed: schema mismatch on column 'price'
```
 
---
 
## Permissions Requirements
 
**Teradata:**
- `SELECT` on all source tables and schemas
- `SELECT` on `DBC.*` system tables (for schema discovery)
**AWS S3:**
- `s3:PutObject`, `s3:GetObject`, `s3:ListBucket` on the configured bucket
**Databricks:**
- `CAN USE` on the target SQL Warehouse
- `CREATE TABLE`, `MODIFY`, `SELECT` on the target schema in Unity Catalog
- A valid Personal Access Token (PAT) or OAuth credential
**Mailgun:**
- A verified sending domain and API key with `send` permissions
---
 
 
## Library Dependencies
 
| Library | Purpose | License |
|---|---|---|
| `teradatasql` | Teradata Python connector | Teradata |
| `pandas` | DataFrame operations and Parquet I/O | BSD |
| `pyarrow` | Parquet file format support | Apache 2.0 |
| `boto3` | AWS S3 client | Apache 2.0 |
| `databricks-sql-connector` | Databricks SQL + MERGE operations | Apache 2.0 |
 
---
 
&copy; 2026 Databricks, Inc. All rights reserved. The source in this accelerator is provided subject to the [Databricks License](https://databricks.com/db-license-source). All included or referenced third-party libraries are subject to the licenses listed above.
