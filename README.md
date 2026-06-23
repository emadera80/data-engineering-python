# Olist PySpark ETL

A containerized ETL pipeline that loads the [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) from CSV files into a layered PostgreSQL data warehouse using PySpark.

## Architecture

```
CSV Files (data/raw/)
      │
      ▼
 raw schema          ← notebooks load CSVs into PostgreSQL as text
      │
      ▼
 staging schema      ← PySpark cleans, casts types, deduplicates
      │
      ▼
 marts schema        ← (next phase) business-level aggregations
      │
 audit schema        ← job logs written after every pipeline run
```

## Stack

| Component | Technology |
|-----------|-----------|
| Compute | PySpark (via Jupyter PySpark Notebook image) |
| Storage | PostgreSQL 16 |
| Orchestration | Docker Compose |
| JDBC Driver | postgresql-42.7.11.jar |
| Notebooks | JupyterLab |

---

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running
- Git Bash or PowerShell terminal
- Olist CSV files downloaded from [Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

---

## Getting Started

### 1. Clone the repository

```bash
git clone <your-repo-url>
cd python-etl
```

### 2. Add your CSV files

Place all downloaded CSV files into `data/raw/`:

```
data/raw/
├── olist_customers_dataset.csv
├── olist_orders_dataset.csv
├── olist_order_items_dataset.csv
├── olist_order_payments_dataset.csv
├── olist_order_reviews_dataset.csv
├── olist_products_dataset.csv
├── olist_sellers_dataset.csv
├── olist_geolocation_dataset.csv
└── product_category_name_translation.csv
```

### 3. Configure environment variables

Create a `.env` file in the project root. This file is never committed to git.

```env
POSTGRES_PORT=5433
POSTGRES_DB=olist_dw
POSTGRES_USER=etl_user
POSTGRES_PASSWORD=your_password
JUPYTER_PORT=8888
```

> **Note:** `POSTGRES_PORT=5433` is the port exposed to your laptop. Containers talk to each other internally on `5432`.

### 4. Start the containers

```bash
docker compose up -d
```

This starts two services:
- `olist_postgres` — PostgreSQL 16 with schemas pre-created via `postgres/init/`
- `olist_pyspark` — Jupyter PySpark notebook server

Verify both are running and healthy:

```bash
docker compose ps
```

Both services should show `healthy` status before proceeding.

### 5. Open JupyterLab

Navigate to `http://localhost:8888` in your browser. All notebooks are under the `notebooks/` folder.

### 6. Run the notebooks in order

| Notebook | Purpose |
|----------|---------|
| `01_test_notebook.ipynb` | Verify Spark and PostgreSQL connectivity |
| `02_load_raw_olist_data.ipynb` | Load CSVs into the `raw` schema |
| `03_build_staging_layer.ipynb` | Prototype staging transformations |

Run each notebook top to bottom before moving to the next.

---

## Running the Staging Job from the Terminal

The staging pipeline runs as a Python module directly inside the container — no Jupyter required.

### Git Bash

```bash
MSYS_NO_PATHCONV=1 docker compose exec pyspark bash -c "cd /home/jovyan/work && python -u -m src.jobs.run_staging_job"
```

### PowerShell

```powershell
docker compose exec pyspark bash -c "cd /home/jovyan/work && python -u -m src.jobs.run_staging_job"
```

### Expected output

```
================================================================================
Starting transformation: customers
Source table: raw.olist_customers
Target table: staging.olist_customers
================================================================================
SUCCESS: staging.olist_customers | read=99441, inserted=99441, rejected=0
...
Phase 3 staging pipeline summary:
+----------+-----------+...
```

A summary table is printed at the end showing status, rows read, inserted, and rejected for all 9 tables.

---

## Verifying the Pipeline Results

### Check the audit log

Every pipeline run writes one row per table to `audit.etl_job_log`. Query it to confirm what ran:

```bash
docker compose exec postgres psql -U etl_user -d olist_dw -c \
  "SELECT pipeline_name, target_table, status, rows_read, rows_inserted, rows_rejected, started_at FROM audit.etl_job_log ORDER BY started_at DESC LIMIT 20;"
```

### Check row counts in staging

```bash
docker compose exec postgres psql -U etl_user -d olist_dw -c \
  "SELECT schemaname, tablename, n_live_tup AS row_count FROM pg_stat_user_tables WHERE schemaname = 'staging' ORDER BY tablename;"
```

### Spot-check a staging table

```bash
docker compose exec postgres psql -U etl_user -d olist_dw -c \
  "SELECT * FROM staging.olist_customers LIMIT 5;"
```

---

## Datasets

| File | Rows (approx.) | Description |
|------|---------------|-------------|
| `olist_customers_dataset.csv` | 99,441 | Customer IDs and zip codes |
| `olist_orders_dataset.csv` | 99,441 | Order headers and timestamps |
| `olist_order_items_dataset.csv` | 112,650 | Line items per order |
| `olist_order_payments_dataset.csv` | 103,886 | Payment method and value |
| `olist_order_reviews_dataset.csv` | 100,000 | Customer review scores and comments |
| `olist_products_dataset.csv` | 32,951 | Product dimensions and category |
| `olist_sellers_dataset.csv` | 3,095 | Seller IDs and zip codes |
| `olist_geolocation_dataset.csv` | 1,000,163 | ZIP code lat/lng coordinates |
| `product_category_name_translation.csv` | 71 | Portuguese to English category names |

---

## Database Schemas

| Schema | Purpose |
|--------|---------|
| `raw` | CSV data loaded as-is, all columns stored as text |
| `staging` | Cleaned, type-cast, deduplicated data ready for analytics |
| `marts` | Business aggregations (future phase) |
| `audit` | ETL job logs and error tracking |

### Audit Tables

| Table | Purpose |
|-------|---------|
| `audit.etl_job_log` | One row per pipeline run per table — status, row counts, timestamps |
| `audit.etl_error_log` | Individual record-level errors with raw JSON payload |
| `audit.file_load_log` | Tracks which CSV files were loaded and when |

---

## Staging Pipeline Logic

For each of the 9 configured tables the pipeline:

1. Reads the source table from the `raw` schema via JDBC
2. Trims all string columns and converts empty strings to `null`
3. Casts columns to their target types (`integer`, `decimal`, `timestamp`)
4. Adds a `_staged_at` metadata timestamp to every row
5. Splits records into valid (all required columns non-null) and rejected
6. Deduplicates valid records using the configured dedupe keys
7. Overwrites the target staging table
8. Appends a result row to `audit.etl_job_log`

---

## Adding a New Table to the Staging Pipeline

1. Add your CSV to `data/raw/` and load it via notebook `02_load_raw_olist_data.ipynb`

2. Add a new entry to `src/config/staging_tables.py`:

```python
"my_new_table": {
    "source_table": "raw.my_new_table",
    "target_table": "staging.my_new_table",
    "required_columns": ["id_column"],
    "dedupe_keys": ["id_column"],
    "cast_rules": {
        "some_number_column": "integer",
        "some_date_column": "timestamp"
    }
}
```

3. Re-run the staging job — the new table will be picked up automatically.

---

## Common Docker Commands

```bash
# Start all services
docker compose up -d

# Stop all services
docker compose down

# Restart a single service (e.g. after changing docker-compose.yaml)
docker compose up -d pyspark

# View live logs for a service
docker compose logs -f pyspark
docker compose logs -f postgres

# Open a bash shell inside the pyspark container
docker compose exec pyspark bash

# Open a PostgreSQL shell
docker compose exec postgres psql -U etl_user -d olist_dw

# Check service status and health
docker compose ps
```

---

## Project Structure

```
python-etl/
├── data/
│   └── raw/                        # Source CSV files (not committed)
├── jars/
│   └── postgresql-42.7.11.jar      # JDBC driver mounted into the container
├── logs/                           # Pipeline log output (not committed)
├── notebooks/
│   ├── 01_test_notebook.ipynb
│   ├── 02_load_raw_olist_data.ipynb
│   └── 03_build_staging_layer.ipynb
├── postgres/
│   └── init/                       # SQL executed on first container start
│       ├── 01_create_schemas.sql
│       └── 02_create_audit_tables.sql
├── src/
│   ├── config/
│   │   └── staging_tables.py       # Table-level ETL config (source, target, cast rules)
│   ├── jobs/
│   │   └── run_staging_job.py      # Pipeline entry point
│   ├── transform/
│   │   └── staging_transformer.py  # Core transformation and validation logic
│   └── utils/
│       ├── audit.py                # Writes to audit.etl_job_log
│       ├── postgres.py             # JDBC read/write helpers
│       └── spark.py                # SparkSession factory
├── docker-compose.yaml
└── .env                            # Not committed — see Getting Started
```

---

## Connecting with DBeaver

Use these settings to connect from your laptop:

| Setting | Value |
|---------|-------|
| Host | `localhost` |
| Port | `5433` |
| Database | `olist_dw` |
| User | `etl_user` |
| Password | value from your `.env` |

> The port is `5433` from your laptop, but `5432` inside the Docker network.

---

## Troubleshooting

### Git Bash converts Linux paths to Windows paths

When running `docker compose exec` from Git Bash, paths like `/opt/conda/bin/python` get rewritten to `C:/Program Files/Git/opt/conda/...`. Prefix your command with `MSYS_NO_PATHCONV=1` to disable this:

```bash
MSYS_NO_PATHCONV=1 docker compose exec pyspark bash -c "..."
```

Or switch to PowerShell which does not have this issue.

### ModuleNotFoundError: No module named 'pyspark'

PySpark is part of the Spark installation, not the conda Python. The `docker-compose.yaml` sets `PYTHONPATH` to include the Spark Python libraries. If you see this error, confirm the container was restarted after the last `docker-compose.yaml` change:

```bash
docker compose up -d pyspark
```

### ModuleNotFoundError: No module named 'src'

The working directory must be `/home/jovyan/work` when running the module. Always include `cd /home/jovyan/work &&` before the Python command:

```bash
docker compose exec pyspark bash -c "cd /home/jovyan/work && python -u -m src.jobs.run_staging_job"
```

### Connection to postgres:5433 refused

Inside Docker, the `pyspark` container connects to PostgreSQL on port `5432` (the internal container port), not `5433` (the host-mapped port). The `docker-compose.yaml` sets `POSTGRES_PORT=5432` for the pyspark service — do not change this to match your `.env` value.

### No output when running the job

Python buffers stdout in non-interactive terminals. Always use the `-u` flag:

```bash
python -u -m src.jobs.run_staging_job
```

The `docker-compose.yaml` also sets `PYTHONUNBUFFERED=1` as a safety net.

### Containers not healthy

Check the logs for errors:

```bash
docker compose logs postgres
docker compose logs pyspark
```

If postgres is not healthy, verify your `.env` credentials match what PostgreSQL was initialized with. To fully reset and reinitialize:

```bash
docker compose down -v   # removes the postgres_data volume
docker compose up -d
```
