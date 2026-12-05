# Chronos

[![CI](https://github.com/Spidey173/Chronos/actions/workflows/ci.yml/badge.svg)](https://github.com/Spidey173/Chronos/actions/workflows/ci.yml)
[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)](pyproject.toml)
[![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-336791?logo=postgresql&logoColor=white)](#)
[![Ruff](https://img.shields.io/badge/code%20style-ruff-000000.svg)](https://github.com/astral-sh/ruff)

An omnichannel retail data engineering, data quality, and Customer 360 analytics pipeline built on Python and PostgreSQL 16—paired with a reusable SCD Type 2 temporal warehouse engine.

## Key Features

- **Calendar-aware multi-format ingestion & quarantine:** Parses mixed retail date/time formats (`YYYY-MM-DD`, `DD/MM/YYYY`, `MM-DD-YY`, `Mon DD, YYYY`, `noon`, `8pm`, `9:5 AM`), rejects impossible calendar dates (`31/02/2025`, `2025-13-40`) and invalid times (`25:61:00`), and routes unparseable rows to `batch_unparsed_quarantine` with 100% row-count reconciliation.
- **Authentic retail domain & privacy-conscious Gold marts:** Builds `view_retail_customer_360`, `view_retail_channel_payment_summary`, and `view_retail_operational_anomalies` in PostgreSQL (`sql/04_retail_warehouse.sql`) while omitting direct contact PII (`email`, `phone`, `customer_name`).
- **Operational anomaly detection (no fabricated fraud labels):** Flags genuine billing and reconciliation exceptions (completed orders with failed payments, refunds without return/cancel status, P99 high-value outliers, outlier-year timestamps) rather than forcing retail data into artificial banking fraud rules.
- **Reusable PostgreSQL SCD Type 2 engine:** Preserves a tested, set-based temporal dimension engine (`sql/02_scd2_merge.sql`, `src/transforms/scd2_engine.py`) with SHA-256 batch idempotency, transactional rollback, and point-in-time joins (`python main.py --reset --demo`).

## Tech Stack

Python 3.10+ · PostgreSQL 16 · psycopg 3 · pandas · NumPy · matplotlib · seaborn · Jupyter · python-dotenv · Docker Compose · pytest · Ruff

## Quick Start

```bash
git clone https://github.com/Spidey173/Chronos.git && cd Chronos
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev,eda]"          # or: pip install -r requirements.lock
cp .env.example .env
docker compose up -d db
python main.py --reset
```

**Windows (PowerShell) — after cloning into `Chronos`:**

```powershell
py -3 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev,eda]"          # or: pip install -r requirements.lock
Copy-Item .env.example .env
docker compose up -d db
python main.py --reset
```

> Requires **Python 3.10+** (`.python-version` tracks `3.14.6`) and **Docker Desktop** (for PostgreSQL 16).

| Variable | Description | Default (`.env.example`) |
| --- | --- | --- |
| `POSTGRES_HOST` | PostgreSQL host | `localhost` |
| `POSTGRES_PORT` | PostgreSQL port | `5433` |
| `POSTGRES_DB` | Database name | `chronos_warehouse` |
| `POSTGRES_USER` | Database user | `chronos` |
| `POSTGRES_PASSWORD` | Database password | `chronos_secure_password` |

See [docs/usage.md](docs/usage.md) for running everything in Docker Compose, executing tests, and CLI flags.

## Architecture

```mermaid
flowchart LR
    Raw["Dirty Retail CSV<br/>data/raw/shop_sales_dirty_dataset.csv"] --> Prep["Cleaning & Date Parser<br/>prepare_shop_sales_batches.py"]
    Prep --> Valid["10 Parsed Batches<br/>data/bronze/shop_sales/batch_*"]
    Prep --> Quar["Quarantine Batch<br/>batch_unparsed_quarantine"]
    Valid --> PG["PostgreSQL 16 Silver<br/>fact_retail_orders"]
    Quar --> PGQ["PostgreSQL 16 Quarantine<br/>fact_retail_quarantine"]
    PG --> Gold["Gold Views<br/>sql/04_retail_warehouse.sql"]
    Gold --> Out["Privacy-Conscious CSVs<br/>data/gold/"]
```

The default pipeline (`main.py` -> `src/ingestion/prepare_shop_sales_batches.py` -> `src/analytics/retail_warehouse_pipeline.py`) cleans, validates, quarantines, and partitions the raw retail CSV into chronological batches based strictly on parsed dates, loads PostgreSQL 16 (`sql/04_retail_warehouse.sql`), verifies 100% row-count reconciliation, and exports privacy-conscious Gold marts using `psycopg.sql.Identifier`. A separate `--demo` mode preserves the reusable PostgreSQL SCD Type 2 temporal engine (`sql/02_scd2_merge.sql`, `src/transforms/scd2_engine.py`, `sql/03_gold_queries.sql`).

## Running the Pipeline, Tests, Benchmarks & EDA

```bash
# 1. Default Chronos Retail pipeline (requires PostgreSQL 16; exports Gold CSVs to data/gold/)
python main.py --reset

# 2. Standalone retail cleaning, quarantine & batching (runs offline without PostgreSQL)
python src/ingestion/prepare_shop_sales_batches.py --source-csv data/raw/shop_sales_dirty_dataset.csv

# 3. Legacy 2-batch SCD Type 2 engine demonstration
python main.py --reset --demo

# 4. Full test suite (54 tests; 28 pure-Python unit tests run offline) and linter
pytest -v
ruff check src/ tests/ benchmarks/ main.py

# 5. Benchmarks (requires PostgreSQL 16; dynamically regenerates docs/benchmarks.md)
python benchmarks/run_benchmarks.py

# 6. Reproducible retail EDA notebook (requires .[eda]; exports 4 charts to reports/figures/)
jupyter nbconvert --to notebook --execute --inplace notebooks/01_retail_sales_and_customer_eda.ipynb
```

## Gold Analytical Views & Privacy-Conscious Marts

Defined in [sql/04_retail_warehouse.sql](sql/04_retail_warehouse.sql) and exported to `data/gold/` on live PostgreSQL runs:

- `retail_customer_360.csv` (`view_retail_customer_360`): 16-column customer summary (loyalty tier, primary city/state, total/completed/cancelled/returned orders, line items, units, net sales, profit, AOV, repeat-customer flag, first/last order date) omitting direct PII (`email`, `phone`, `customer_name`).
- `retail_channel_payment_summary.csv` (`view_retail_channel_payment_summary`): Revenue, profit, margin %, and cancellation/return rates across `sales_channel` and `payment_method`.
- `retail_operational_anomalies.csv` (`view_retail_operational_anomalies`): Surfaces billing and reconciliation exceptions (`COMPLETED_ORDER_WITH_FAILED_PAYMENT`, `REFUNDED_WITHOUT_RETURN_OR_CANCEL`, `HIGH_VALUE_P99_OUTLIER`, `OUTLIER_YEAR_TIMESTAMP`) without fabricating fraud labels.

## Data Quality Improvement: Before vs. After Multi-Format Date Parsing

| Metric | Before (ISO-Only Parser) | After (Calendar-Aware Multi-Format) | Impact |
| --- | --- | --- | --- |
| **Valid Order Line Items** | 11,264 (92.71%) | **11,772 (96.89%)** | **+508 recovered rows** |
| **Quarantined Rows** | 886 (7.29%) | **378 (3.11%)** | **-508 false rejections** |
| **Retained Net Sales** | INR 29,172,807.32 | **INR 30,573,015.25** | **+INR 1,400,207.93 recovered** |
| **Unparseable Date Routing** | Dumped into `batch_2025_q4` | Isolated in `batch_unparsed_quarantine` | Zero batch contamination |
| **Row Reconciliation** | 100% | **100%** (`11,772 + 378 == 12,150`) | Full audit lineage preserved |

## Key Findings & Business Recommendations

> **Dataset Provenance & Disclaimer:** All analytical metrics and charts below are computed directly from `data/raw/shop_sales_dirty_dataset.csv`—a **synthetic dirty omnichannel retail dataset** ("Urban Basket", 12,150 raw line items across 43 columns, 1,400 customers, 5 Indian cities, and `example.com` emails) analyzed in [notebooks/01_retail_sales_and_customer_eda.ipynb](notebooks/01_retail_sales_and_customer_eda.ipynb). Operational anomaly flags represent billing and reconciliation exceptions for review, not confirmed fraud.

### Retail Business KPIs (`shop_sales_dirty_dataset.csv`)

| KPI | Measured Value |
| --- | --- |
| **Raw CSV Rows** | 12,150 (100% reconciled: 11,772 valid + 378 quarantined) |
| **Quarantined Defect Rows** | 378 (3.11%: 150 duplicates, 68 invalid net sales, 40 null times, 37 invalid times `25:61:00`, 32 missing customer IDs, 30 invalid quantities, 14 impossible dates, 7 `not_recorded` dates) |
| **Unique Customers / Orders** | 1,400 customers · 8,841 unique orders (99.71% repeat-purchase rate) |
| **Total Retained Net Sales** | INR 30,573,015.25 (INR 30.57M) · Excluded quarantined value: INR 725,469.21 |
| **Total Profit / Margin** | INR 14,420,777.60 (47.17% gross margin) |
| **Average Order Value (AOV)** | INR 3,458.09 (Avg Lifetime Net Spend: INR 21,837.87/customer) |
| **Line-Item Net Sales Distribution** | Mean INR 2,597.10 · Median INR 1,295.49 · Skewness `+4.60` · P90 INR 6,146 · P99 INR 18,811 |
| **Cancellation / Return Rates** | 19.86% cancelled · 3.95% returned |
| **Operational Anomalies Flagged** | 2,317 line items (1,267 refunded without return/cancel · 942 completed with failed payment · 96 P99 outliers · 12 outlier-year timestamps) |

### Visual Analysis

![Monthly Retail Revenue, Order Volume & Category Mix](reports/figures/transaction_trends.png)

![Retail Line-Item Net Sales Distribution & IQR Outliers](reports/figures/transaction_amount_distribution.png)

![Channel Performance, Payment Mix & Store Operating Hours](reports/figures/channel_and_hourly_performance.png)

![Customer Loyalty Tiers & Lifetime Spend Distribution](reports/figures/customer_segment_analysis.png)

### Key Findings & Linked Recommendations

1. **Multi-Format Date/Time Parsing Recovers 508 Valid Line Items (INR 1.40M) While Preserving Strict Calendar Validation**
   - **Observed Metric:** Supporting valid retail formats (`DD/MM/YYYY`, `MM-DD-YY`, `Mon DD, YYYY`, `noon`, `8pm`, `9:5 AM`) cut false quarantine rejections from **886 (7.29%)** down to **378 (3.11%)**, while still catching impossible dates (`31/02/2025`, `2025-13-40`) and invalid times (`25:61:00`).
   - **Recommendation:** Enforce canonical ISO-8601 timestamps at POS/e-commerce ingestion APIs and alert engineering whenever `fact_retail_quarantine` exceeds 1% of daily volume.

2. **In-Store Drives 63.1% of Revenue, While Payment Mix Is Evenly Distributed Across 6 Methods**
   - **Observed Metric:** `In-Store` generates **INR 19.30M** (7,587 lines, 20.43% cancel rate), `Online` generates **INR 9.61M** (3,575 lines, 19.05% cancel rate), and `Phone Order` generates **INR 1.63M** (596 lines, 17.62% cancel rate). Demand operates strictly within store hours (`08:00–22:59`), and payment revenue is evenly balanced across UPI (INR 5.33M), Cash (INR 5.32M), Debit Card (INR 5.02M), Credit Card (INR 4.93M), Wallet (INR 4.86M), and Net Banking (INR 4.85M).
   - **Recommendation:** Focus cancellation-reduction initiatives on In-Store and Online fulfillment workflows rather than payment-method gating.

3. **Billing & Status Reconciliation Gaps Affect 2,209 Line Items (18.8% of Valid Orders)**
   - **Observed Metric:** `view_retail_operational_anomalies` identifies **1,267** line items marked `Refunded` despite not being `Returned` or `Cancelled`, plus **942** `Completed` orders whose `PaymentStatus` is `Failed`.
   - **Recommendation:** Add state-machine validation between the order management system (OMS) and payment gateway before marking orders `Completed` or issuing refunds.

4. **Loyalty Tiers Show Flat Per-Customer Spend, Signaling an Opportunity to Rebalance Tier Incentives**
   - **Observed Metric:** Across 1,400 customers, average lifetime net spend is nearly flat across `Bronze` (608 customers, INR 21.83K), `Silver` (436, INR 22.34K), `Gold` (274, INR 21.68K), and `Platinum` (82, INR 19.75K).
   - **Recommendation:** Audit loyalty-tier qualification thresholds and tie Platinum/Gold benefits to basket size and retention rather than static enrollment.

## Documentation & References

- [notebooks/01_retail_sales_and_customer_eda.ipynb](notebooks/01_retail_sales_and_customer_eda.ipynb) — Executable retail EDA notebook backed by `data/raw/shop_sales_dirty_dataset.csv`.
- [sql/04_retail_warehouse.sql](sql/04_retail_warehouse.sql) — Retail Silver tables and privacy-conscious Gold analytical views.
- [docs/design_notes.md](docs/design_notes.md) — Reusable PostgreSQL SCD Type 2 engine design, out-of-order backfills, and checksum idempotency.
- [docs/benchmarks.md](docs/benchmarks.md) — PostgreSQL 16 SCD2 and point-in-time join benchmark methodology and plans.
- [docs/usage.md](docs/usage.md) — CLI flags, Docker Compose run, Gold view schemas, test suite breakdown, and limitations.
