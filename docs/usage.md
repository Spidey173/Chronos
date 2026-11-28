# Chronos Usage, Testing & Warehouse Reference

## Running with Docker Compose

Run PostgreSQL 16 and the end-to-end pipeline together:

```bash
docker compose up --build
```

The `app` service connects to the `db` container (`POSTGRES_HOST=db`, `POSTGRES_PORT=5432`) and executes `python main.py`.

## Running Locally

Start only PostgreSQL 16 via Docker Compose (defaults to port `5433` per `.env.example`):

```bash
docker compose up -d db
```

Execute the orchestrator (`main.py`):

- `python main.py` — Initializes tables if missing, generates the two demo batches (`batch_2024_01_01` and `batch_2026_05_11`), skips batches whose SHA-256 checksum already succeeded in `batch_log`, builds Gold views, exports CSVs, and runs data quality checks.
- `python main.py --reset` — Drops and recreates all staging tables, Silver tables, `batch_log`, and Gold views before running.

## Individual Scripts

- `python src/ingestion/ingest_bronze.py [batch_name]` — Loads raw CSVs from `data/bronze/<batch_name>/` into `stg_raw_*` staging tables.
- `python src/transforms/scd2_engine.py [batch_name]` — Runs Silver-layer upserts and set-based SCD Type 2 address merges.
- `python src/analytics/generate_gold_reports.py` — Exports Gold views to CSV in `data/gold/`.
- `python src/quality/data_quality_tests.py` — Runs the 4 SQL data quality assertions against PostgreSQL.
- `python benchmarks/run_benchmarks.py` — Runs the SCD2 and point-in-time join benchmarks (see [docs/benchmarks.md](benchmarks.md)).

## Gold Analytical Views

Defined in [sql/03_gold_queries.sql](../sql/03_gold_queries.sql) and exported to `data/gold/`:

| View | Exported CSV | Purpose |
| --- | --- | --- |
| `view_point_in_time_transactions` | `point_in_time_audit_report.csv` | Joins each transaction to the customer's `COMMUNICATION` address active at `txn_timestamp`. |
| `view_fraud_geo_mismatch_alerts` | `fraud_geo_mismatch_alerts.csv` | Flags `ATM` and `POS_PURCHASE` transactions where `merchant_city` differs from the customer's registered city at transaction time (`HIGH_RISK_GEO_MISMATCH`). |
| `view_customer_360_mart` | `customer_360_executive_mart.csv` | Aggregates each customer's KYC status, current city/state, account count, transaction count, and deposit/spend totals. |

## Tests and Linting

Requires a running PostgreSQL 16 instance matching `.env` (or environment variables):

```bash
pytest tests/ --cov=src --cov-report=term-missing
ruff check .
ruff format --check .
```

The suite in `tests/` contains 16 tests across `tests/test_scd2_unit.py` (6), `tests/test_data_quality.py` (4), and `tests/test_pipeline_integration.py` (6).

## Scope and Limitations

- **Single-node PostgreSQL 16:** Built for single-node relational workloads rather than distributed MPP warehouses.
- **Micro-batch CSV ingestion:** Processes batch directories in `data/bronze/`, not continuous event streams.

