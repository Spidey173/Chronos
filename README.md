# ⏳ Chronos: Banking Data Warehouse & SCD Type 2 Pipeline

[![CI](https://github.com/Spidey173/Chronos/actions/workflows/ci.yml/badge.svg)](https://github.com/Spidey173/Chronos/actions/workflows/ci.yml)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-336791?logo=postgresql&logoColor=white)](#)
[![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)](#)
[![Tests](https://img.shields.io/badge/Tests-16%20Passed-brightgreen)](#)
[![Code style: ruff](https://img.shields.io/badge/code%20style-ruff-000000.svg)](https://github.com/astral-sh/ruff)

A point-in-time banking data pipeline built with **Python 3.11** and **PostgreSQL 16**. It tracks historical customer address changes using **Slowly Changing Dimensions (SCD Type 2)**, enriches transactions with their exact point-in-time location, and flags location-based fraud anomalies using the **Medallion Architecture (Bronze → Silver → Gold)**.

---

## 💡 The Problem & The Solution

### Why this project exists
In a typical banking database, when a customer moves from **Udupi** to **Bangalore**, a naive system simply updates the customer record in place:
```sql
UPDATE customers SET city = 'Bangalore' WHERE customer_id = 'C101';
```

**The problem:** If that customer withdrew ₹10,000 at an ATM in Udupi back in 2024, an audit query today will falsely show they lived in Bangalore at the time. This breaks audit compliance and produces false-positive fraud alerts.

**The solution (SCD Type 2):**  
Instead of overwriting old records, Chronos versions them:
1. **Close the old address:** `valid_to = '2026-05-11'`, `is_current = FALSE`
2. **Open the new address:** `valid_from = '2026-05-11'`, `valid_to = NULL`, `is_current = TRUE`

Now, past transactions in 2024 correctly match Udupi, and new transactions in 2026 match Bangalore.

---

## 🏗️ Architecture

Chronos follows the **Medallion Architecture**:

```mermaid
graph LR
    subgraph Bronze [Bronze - Raw CSVs]
        B[Staging Tables<br/>Raw extracts + audit metadata]
    end

    subgraph Silver [Silver - Conformed Warehouse]
        S1[dim_customers]
        S2[dim_customer_addresses<br/>SCD Type 2]
        S3[fact_transactions]
        LOG[(batch_log)]
    end

    subgraph Gold [Gold - Analytical Marts]
        G1[view_point_in_time_transactions]
        G2[view_fraud_geo_mismatch_alerts]
        G3[view_customer_360_mart]
    end

    Bronze --> Silver --> Gold
```

* **Bronze:** Ingests raw batch CSVs into staging tables with audit metadata (`_source_batch`, `_ingested_at`).
* **Silver:** Cleans and transforms records using set-based SQL merges and SCD Type 2 versioning.
* **Gold:** Provides analytical views for audit reconciliation, fraud geo-mismatches, and customer 360 summaries.

---

## ⚡ Key Features

1. **Set-Based SCD Type 2 Engine:** Replaced slow row-by-row cursor loops with set-based PostgreSQL SQL using window functions (`LEAD`, `ROW_NUMBER()`). Achieves **14.7x faster ingestion** (over 43,000 rows/sec at 100k scale).
2. **Point-in-Time (PIT) Joins:** Joins transactions to the address active at the exact transaction second using non-equi joins (`txn_timestamp BETWEEN valid_from AND valid_to`).
3. **Idempotent & Resilient Batches:** Uses SHA-256 directory hashing and a `batch_log` table. Re-running an already-processed batch skips automatically (`[IDEMPOTENT SKIP]`), and failed batches roll back cleanly.
4. **Physical DB Invariants:** Uses a partial unique index (`WHERE is_current = TRUE`) so duplicate active records are physically impossible at the database level.

---

## 📊 Benchmarks at a Glance

All benchmarks were run locally on an **Apple Silicon M1 (8 cores), 8GB RAM, PostgreSQL 16 on Docker**.

### SCD2 Ingestion: Set-Based vs Row-by-Row Baseline
| Scale | Row-by-Row (Old) | Set-Based (New) | Speedup |
| :---: | :---: | :---: | :---: |
| **10,000 rows** | 3.33 s | **0.26 s** | **12.6x** |
| **100,000 rows** | 33.42 s | **2.28 s** | **14.7x** |
| **1,000,000 rows** | 342.79 s (5.7 min) | **38.13 s** | **9.0x** |

### Point-in-Time Query Optimization
* **Single-Customer PIT Audit Lookup:** **0.033 ms** with temporal index vs **11.43 ms** without index (**346x speedup**).
* **Full Join (100k / 1M transactions):** Takes ~95 ms (100k) and ~495 ms (1M). The optimizer uses a `Parallel Hash Join` for full table scans.

*(For detailed execution plans, buffer stats, and Postgres memory analysis, see [docs/benchmarks.md](docs/benchmarks.md).)*

---

## 🚀 Quickstart

### Option 1: Run with Docker Compose (Recommended)

```bash
# 1. Clone the repository
git clone https://github.com/Spidey173/Chronos.git
cd Chronos

# 2. Start PostgreSQL and run the pipeline
docker compose up --build
```

### Option 2: Run Locally with Python

```bash
# 1. Create a virtual environment and install dependencies
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"

# 2. Configure environment (copy example)
cp .env.example .env

# 3. Run the end-to-end pipeline
python main.py --reset

# 4. Run the test suite
pytest tests/ -v
```

---

## 🧪 Testing & Quality

16 automated tests covering SCD2 edge cases, database constraints, and pipeline idempotency:

```bash
pytest tests/ --cov=src --cov-report=term-missing
```

* **Core Pipeline Orchestrator (`src/pipeline.py`):** **93% coverage**
* **SCD2 Transform Engine (`src/transforms/scd2_engine.py`):** **85% coverage**
* **Bronze Ingestion (`src/ingestion/ingest_bronze.py`):** **81% coverage**
* **Total Repository Coverage:** **62%** (16/16 tests passing)

---

## 📁 Project Structure

```
Chronos/
├── docker-compose.yml              # PostgreSQL 16 & app service
├── main.py                         # Master orchestrator script
├── sql/
│   ├── 01_ddl_schema.sql           # Schema DDL with partial indexes & constraints
│   ├── 02_scd2_merge.sql           # Pure SQL SCD Type 2 pattern reference
│   └── 03_gold_queries.sql         # Point-in-Time, Fraud & Customer 360 views
├── src/
│   ├── db.py                       # PostgreSQL connection manager (psycopg 3)
│   ├── pipeline.py                 # Transactional & idempotent batch runner
│   ├── ingestion/ingest_bronze.py  # Staging loader with metadata tracking
│   ├── transforms/scd2_engine.py   # Set-based SCD2 merge engine
│   ├── quality/                    # Data quality assertions
│   └── analytics/                  # Gold layer CSV export utilities
├── tests/                          # Pytest suite (unit, DQ, integration)
├── benchmarks/                     # Benchmark runners & row-by-row baseline
└── docs/
    ├── benchmarks.md               # Full empirical performance report
    └── design_notes.md             # Technical design notes & interview prep
```

---

## 📚 Deep Dives & Documentation

* [docs/design_notes.md](docs/design_notes.md): Explains how window functions resolve intra-batch conflicts, how out-of-order records are backfilled, and how checksum idempotency works.
* [docs/benchmarks.md](docs/benchmarks.md): Full benchmark methodology, `EXPLAIN (ANALYZE, BUFFERS)` execution plans, and Postgres memory analysis.

---

## ⚠️ Limitations

1. **Single-Node Database:** Built on PostgreSQL 16. Designed for single-node relational workloads, not distributed MPP warehouses (like Snowflake or BigQuery).
2. **Micro-Batch Processing:** Structured for scheduled batch files, not real-time streaming engines (like Apache Flink).
