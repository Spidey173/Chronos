# Chronos Usage, Testing & Warehouse Reference

## Running with Docker Compose

Run PostgreSQL 16 and the end-to-end retail pipeline together:

```bash
docker compose up --build
```

The `app` service connects to the `db` container (`POSTGRES_HOST=db`, `POSTGRES_PORT=5432`) and executes `python main.py`.

## Running Locally

Start PostgreSQL 16 via Docker Compose (defaults to port `5433` per `.env.example`):

```bash
docker compose up -d db
```

### Orchestrator CLI Commands (`main.py`)

| Command | Behavior |
| --- | --- |
| `python main.py` | Default **Chronos Retail** pipeline: cleans, validates, quarantines, and partitions `data/raw/shop_sales_dirty_dataset.csv` into chronological Bronze batches (`data/bronze/shop_sales/`), loads `fact_retail_orders` and `fact_retail_quarantine` in PostgreSQL 16 (`sql/04_retail_warehouse.sql`), creates the 3 privacy-conscious Gold views, and exports CSVs to `data/gold/`. |
| `python main.py --reset` | Drops and recreates the retail warehouse schema (`sql/04_retail_warehouse.sql`) before running the full retail pipeline and exporting fresh Gold CSVs. **Replaces existing warehouse tables in the target local database.** |
| `python main.py --source-csv <path>` | Runs the retail pipeline against a custom CSV matching the `shop_sales_dirty_dataset.csv` schema. |
| `python main.py --reset --demo` | Runs the legacy 2-batch SCD Type 2 engine demonstration (`sql/01_ddl_schema.sql`, `sql/02_scd2_merge.sql`, `sql/03_gold_queries.sql`) using the small banking fixture under `data/bronze/batch_2024_01_01` and `batch_2026_05_11`. |

## Individual Scripts

- `python src/ingestion/prepare_shop_sales_batches.py --source-csv data/raw/shop_sales_dirty_dataset.csv` — Runs the standalone retail cleaning, multi-format date/time parsing, quarantine routing, and quarterly batching pipeline (runs offline without PostgreSQL).
- `python src/analytics/retail_warehouse_pipeline.py --reset` — Loads the prepared retail batches into PostgreSQL 16, creates Gold views, verifies 100% row-count reconciliation, and exports Gold CSVs to `data/gold/`.
- `python src/ingestion/ingest_bronze.py [batch_name]` — Legacy SCD2 Bronze loader (`stg_raw_*`) using safe `psycopg.sql.Identifier` composition.
- `python src/transforms/scd2_engine.py [batch_name]` — Legacy SCD Type 2 engine (`sql/02_scd2_merge.sql`) with city/state standardization, calendar-aware timestamp validation, and transaction quarantine.
- `python src/analytics/generate_gold_reports.py` — Exports legacy SCD2 Gold views to CSV in `data/gold/`.
- `python src/quality/data_quality_tests.py` — Runs the 5 automated SQL data quality assertions against the SCD2 schema.
- `python benchmarks/run_benchmarks.py` — Runs the PostgreSQL 16 SCD2 and point-in-time join benchmarks and regenerates [docs/benchmarks.md](benchmarks.md) dynamically from measured timings (no hardcoded speedup constants).
- `jupyter nbconvert --to notebook --execute --inplace notebooks/01_retail_sales_and_customer_eda.ipynb` — Executes the retail EDA notebook end-to-end and exports all 4 figures to `reports/figures/`.

## Retail Silver & Gold Schema Reference (`sql/04_retail_warehouse.sql`)

### Quarantine Audit Table (`fact_retail_quarantine`)
Invalid staged retail rows (duplicate `RecordID`, missing/sentinel `CustomerID`, null/non-numeric/non-positive `NetSales_INR`, invalid `Quantity`, impossible calendar dates like `31/02/2025` or `2025-13-40`, `not_recorded` dates, or invalid times like `25:61:00`) are routed to `batch_unparsed_quarantine` and loaded into `fact_retail_quarantine` with raw timestamp/amount strings and explicit `rejection_reason` values—achieving 100% reconciliation (`valid + quarantined == raw`).

### Gold Analytical Views
Defined in [sql/04_retail_warehouse.sql](../sql/04_retail_warehouse.sql) and exported to `data/gold/`:

| View | Exported CSV | Schema & Purpose |
| --- | --- | --- |
| `view_retail_customer_360` | `retail_customer_360.csv` | Privacy-conscious 16-column Customer 360 mart (`customer_id`, `loyalty_tier`, `primary_city`, `primary_state`, `total_orders`, `total_line_items`, `completed_orders`, `cancelled_orders`, `returned_orders`, `total_units`, `total_net_sales_inr`, `total_profit_inr`, `avg_order_value_inr`, `is_repeat_customer`, `first_order_date`, `last_order_date`). Omits direct PII (`email`, `phone`, `customer_name`). |
| `view_retail_channel_payment_summary` | `retail_channel_payment_summary.csv` | Aggregates orders, line items, gross/net sales, profit, margin %, and cancellation/return counts by `sales_channel` and `payment_method`. |
| `view_retail_operational_anomalies` | `retail_operational_anomalies.csv` | Flags genuine retail operational/reconciliation anomalies (`COMPLETED_ORDER_WITH_FAILED_PAYMENT`, `REFUNDED_WITHOUT_RETURN_OR_CANCEL`, `HIGH_VALUE_P99_OUTLIER`, `OUTLIER_YEAR_TIMESTAMP`) without labeling them as confirmed fraud. |

## Tests and Linting

Pure-Python unit tests run without a database; PostgreSQL integration tests require a running PostgreSQL 16 instance matching `.env`:

```bash
# Full suite (54 tests; requires PostgreSQL 16 for 26 DB-backed tests)
pytest -v
pytest tests/ --cov=src --cov-report=term-missing

# Offline pure-Python unit tests (28 tests; no database required)
pytest tests/test_retail_pipeline.py -v

# Linting
ruff check src/ tests/ benchmarks/ main.py
```

The suite in `tests/` collects **54 tests** across:
- `tests/test_retail_pipeline.py` (9 tests: multi-format date/time parsing, strict ambiguity handling, impossible calendar dates/times, `batch_unparsed_quarantine` routing, currency/text cleaning, Gold SQL PII omission, and full 12,150-row dataset reconciliation)
- `tests/test_scd2_unit.py` (10 tests: SCD2 edge cases, geo standardization, transaction quarantine, SQL single-source-of-truth, dynamic benchmark math)
- `tests/test_data_quality.py` (6 tests: all 5 DQ assertions + missing-row reconciliation failure detection)
- `tests/test_pipeline_integration.py` (9 tests: E2E SCD2 batches, idempotency, rollback, PIT resolution, POS/ATM channel matrix, Customer 360 fan-out & `TRANSFER`, missing address preservation)
- `tests/test_validation_and_safety.py` (20 tests: calendar-aware timestamp validation, safe `psycopg.sql.Identifier` composition, executive mart PII omission, deterministic duplicate customer/account upserts)

## Scope and Limitations

- **Synthetic dirty retail source:** `data/raw/shop_sales_dirty_dataset.csv` is a synthetic omnichannel retail dataset ("Urban Basket", 12,150 rows, `example.com` emails), not production enterprise data.
- **No fabricated fraud labels:** Operational anomalies (such as completed orders paired with failed payments) are surfaced strictly as billing/reconciliation exceptions for review, not confirmed fraud.
- **Single-node PostgreSQL 16:** Built for single-node relational batch workloads rather than distributed MPP warehouses or real-time streaming.
- **Ambiguous numeric dates:** Empirical dataset profiling confirms `XX-XX-XX` uses `MM-DD-YY` and `XX/XX/YYYY` uses `DD/MM/YYYY`; `strict_ambiguity=True` is available in `src/ingestion/date_utils.py` if strict rejection of ambiguous dates is preferred.
