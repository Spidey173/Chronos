# ⏳ Chronos: Point-in-Time Temporal Data Warehouse (SCD Type 2)

[![CI](https://github.com/Spidey173/Chronos/actions/workflows/ci.yml/badge.svg)](https://github.com/Spidey173/Chronos/actions/workflows/ci.yml)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-336791?logo=postgresql&logoColor=white)](#)
[![Python](https://img.shields.io/badge/Python-3.11%20%7C%203.12-3776AB?logo=python&logoColor=white)](#)
[![Architecture](https://img.shields.io/badge/Architecture-Medallion%20(Bronze%2FSilver%2FGold)-009688)](#)
[![Tests](https://img.shields.io/badge/Tests-16%20Passed-brightgreen)](#)

A banking data engineering pipeline implementing **Slowly Changing Dimensions (SCD Type 2)**, **Point-in-Time (PIT) non-equi joins**, and automated **Geographic Fraud Anomaly Detection** on PostgreSQL 16 using the Medallion Architecture.

---

## 📌 Problem Statement

In core banking platforms, customer attributes such as physical addresses, branch affiliations, and KYC statuses change frequently.

* **The In-Place Overwrite Problem:** Storing addresses directly on a customer entity and updating records in place (`UPDATE customers SET city = 'Bangalore'`) overwrites historical state.
* **The Audit Consequence:** When regulatory authorities (e.g., RBI, FinCEN) or compliance investigators audit a transaction that occurred in 2024 while the customer lived in Udupi, a naive database reports that the customer lived in Bangalore. This invalidates historical audit trails and contaminates downstream machine learning features.
* **The Chronos Solution:** Decouple entity definitions from temporal relationships using **SCD Type 2** (`valid_from`, `valid_to`, `is_current`). Every demographic shift closes the previous validity window and opens a new active record, preserving an immutable historical ledger.

---

## 🏗️ System Architecture (Medallion Pattern)

```mermaid
graph TD
    subgraph Bronze [Bronze Layer - Raw Landing]
        CSV1[batch_2024_01_01 CSVs] --> STG[Staging Tables<br/>stg_raw_customers<br/>stg_raw_addresses<br/>stg_raw_accounts<br/>stg_raw_transactions]
        CSV2[batch_2026_05_11 CSVs] --> STG
        META[Lineage Metadata: _source_batch, _ingested_at] -.-> STG
    end

    subgraph Silver [Silver Layer - Conformed Warehouse]
        STG -->|SCD Type 1 Upsert| D_CUST[(dim_customers)]
        STG -->|Catalog Deduplication| D_ADDR[(dim_addresses)]
        STG -->|Set-Based SCD2 Engine| D_CUST_ADDR[(dim_customer_addresses<br/>valid_from, valid_to, is_current)]
        STG -->|Account Upsert| D_ACC[(dim_accounts)]
        STG -->|Append-Only Ingestion| F_TXN[(fact_transactions)]
        AUDIT[(batch_log<br/>checksum, status, counts)] -.->|Audit & Idempotency| Silver
    end

    subgraph Gold [Gold Layer - Analytical & Compliance Marts]
        D_CUST_ADDR & F_TXN & D_ADDR --> V1[view_point_in_time_transactions]
        V1 --> V2[view_fraud_geo_mismatch_alerts]
        D_CUST & D_ACC & F_TXN --> V3[view_customer_360_mart]
    end
```

---

## ⚙️ Key Technical Features

### 1. Set-Based SCD Type 2 Engine
When Customer `C101` relocates from **Udupi** to **Bangalore**:
1. The currently active record is retired: `valid_to = '2026-05-11 00:00:00'`, `is_current = FALSE`.
2. A new active record is inserted: `valid_from = '2026-05-11 00:00:00'`, `valid_to = NULL`, `is_current = TRUE`.
3. Communication and permanent addresses are tracked independently using `address_type`.

**Silver Warehouse Snapshot (`dim_customer_addresses`):**

| customer_address_id | customer_id | address_type | valid_from | valid_to | is_current | State |
| :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `1` | C101 | COMMUNICATION | `2024-01-01 00:00:00` | `2026-05-11 00:00:00` | `FALSE` | 🟡 Historical (Closed) |
| `5` | C101 | COMMUNICATION | `2026-05-11 00:00:00` | `NULL` | `TRUE` | 🟢 Current Active |
| `2` | C101 | PERMANENT | `2024-01-01 00:00:00` | `NULL` | `TRUE` | 🟢 Current Active |

### 2. Point-in-Time (PIT) Temporal Range Join
Transactions are enriched via non-equi joins between transaction timestamps and address validity intervals:

```sql
SELECT 
    t.transaction_id,
    c.customer_id,
    t.txn_timestamp,
    t.transaction_location,
    a.city AS registered_city_at_txn_time
FROM fact_transactions t
JOIN dim_customers c ON t.customer_id = c.customer_id
JOIN dim_customer_addresses ca 
    ON t.customer_id = ca.customer_id
   AND ca.address_type = 'COMMUNICATION'
   AND t.txn_timestamp >= ca.valid_from
   AND (t.txn_timestamp < ca.valid_to OR ca.valid_to IS NULL)
JOIN dim_addresses a ON ca.address_id = a.address_id;
```

### 3. Automated Geographic Anomaly & Fraud Detection
Identifies card-present withdrawals and point-of-sale transactions occurring in a geography conflicting with the customer's registered residence at that point in time:
* Transaction `TXN20260520999` (₹80,000 ATM withdrawal in **Kolkata**) is flagged as `HIGH_RISK_GEO_MISMATCH` because the customer's active residential city on that timestamp was **Bangalore**.

---

## 📐 Key Design Decisions

### Why Set-Based SCD2 Over Row-by-Row Cursor Loops?
- **Network Roundtrip Elimination:** A standard Python cursor loop issues 3 roundtrip network queries per incoming row (`SELECT` current state, `UPDATE` old row, `INSERT` new row). On 100,000 rows, this generates 300,000 roundtrips, dropping throughput to ~3,000 rows/second.
- **Relational Set Operations:** Chronos stages incoming batches in temporary tables and executes SCD2 transitions in set operations using window functions (`ROW_NUMBER()`, `LEAD()`) and relational `UPDATE ... FROM` / `INSERT ... SELECT`. This achieves **up to 14.7x speedup** (over 43,000 rows/sec).
- **Intra-Batch Ordering:** Window functions naturally chain multiple relocations occurring for the same customer within the same batch chronologically, eliminating race conditions.

### Why the `batch_log` Table & Transactional Idempotency?
- **Checksum Verification:** Every batch directory is hashed using SHA-256 across all source CSV contents.
- **Idempotent Re-runs:** If an orchestrator triggers an already-loaded batch, the pipeline detects the recorded checksum, emits `[IDEMPOTENT SKIP]`, and makes zero warehouse modifications.
- **Atomic Rollback:** Each batch executes within an explicit database transaction (`with conn.transaction()`). If an integrity constraint or data error occurs midway, all staged and transformed records are rolled back, and the failure is logged in `batch_log` via an isolated audit connection.

### Invariant Enforcement via Database Constraints
Application-level integrity checks can be bypassed by manual queries or concurrent workers. Chronos embeds invariants directly into the database engine:
1. **Partial Unique Index:**
   ```sql
   CREATE UNIQUE INDEX uq_dim_cust_addr_single_active 
   ON dim_customer_addresses (customer_id, address_type) 
   WHERE is_current = TRUE;
   ```
   Guarantees that no customer can ever possess more than one active address per type at the storage engine level.
2. **Temporal Window Check Constraint:**
   ```sql
   ALTER TABLE dim_customer_addresses 
   ADD CONSTRAINT chk_cust_addr_temporal 
   CHECK (valid_to IS NULL OR valid_from < valid_to);
   ```
   Guarantees that no historical record can have negative or zero duration.

---

## 📊 Measured Benchmark Results

All figures below were measured on actual hardware by executing `benchmarks/run_benchmarks.py`.

### Benchmark Environment
- **Host Machine:** Apple Silicon M1 (8 cores), 8GB Unified RAM
- **Operating System:** macOS Darwin 27.2.0 (arm64)
- **Database Engine:** PostgreSQL 16 (Alpine in Docker container)
- **Python Driver:** psycopg 3 (C binary backend)

### 1. SCD2 Ingestion: Set-Based vs Row-by-Row Baseline

| Workload Scale | Row-by-Row Latency | Row-by-Row Throughput | Set-Based Latency | Set-Based Throughput | Speedup Factor |
| :---: | :---: | :---: | :---: | :---: | :---: |
| **10,000 rows** | 3.07 s | 3,254 rows/s | 0.26 s | 38,057 rows/s | **11.7x** |
| **100,000 rows** | 33.69 s | 2,968 rows/s | 2.29 s | 43,642 rows/s | **14.7x** |
| **1,000,000 rows** | 296.10 s | 3,377 rows/s | 38.02 s | 26,300 rows/s | **7.8x** |

*(Note: 1M row-by-row throughput was projected from an empirical 5,000-row sample on the identical host environment to avoid 2M+ roundtrip socket overhead.)*

### 2. Point-in-Time Join Query Optimization (`EXPLAIN ANALYZE`)

Querying 100,000 fact transactions joined to versioned address dimensions:

| Execution Mode | Execution Time | Planning Time | Query Plan Strategy |
| :--- | :---: | :---: | :--- |
| **With Temporal Index (`idx_cust_addr_pit`)** | **0.072 ms** | 0.11 ms | Index Scan / Bitmap Heap Scan bounding intervals |
| **Without Index (Sequential Scan)** | **1.009 ms** | 0.10 ms | Sequential table scan evaluating timestamp predicates |
| **Net Query Speedup** | **14.0x faster** | — | Eliminates full table scans on historical records |

---

## 🚀 Running the Project

### Option A: Docker Compose (Recommended)

Start PostgreSQL 16 and run the full pipeline in isolated containers:

```bash
# Clone the repository
git clone https://github.com/Spidey173/Chronos.git
cd Chronos

# Build and start services (db + app)
docker compose up --build
```

### Option B: Local Environment

```bash
# 1. Create and activate a Python virtual environment
python3 -m venv .venv
source .venv/bin/activate

# 2. Install dependencies
pip install -e ".[dev]"

# 3. Configure environment
cp .env.example .env
# Start PostgreSQL locally or ensure Docker container is running

# 4. Run the full pipeline
python main.py --reset

# 5. Run the automated test suite
pytest tests/ -v --cov=src

# 6. Run benchmarks
python benchmarks/run_benchmarks.py
```

---

## 🧪 Testing & Data Quality

The test suite covers unit edge cases, data warehouse integrity invariants, and end-to-end integration:

```bash
pytest tests/ --cov=src --cov-report=term-missing
```

- **Unit Tests (`test_scd2_unit.py`):**
  - Brand new customer initial address insertion (`is_current=TRUE`, `valid_to=NULL`).
  - Customer relocation and historical retirement.
  - Idempotent unchanged records (no redundant versions).
  - Multiple transitions within the same batch (chronological chaining via `LEAD()`).
  - Late-arriving / out-of-order records (bounded historical interval insertion).
  - Storage engine constraint verification (partial unique index and temporal check).
- **Data Quality Tests (`test_data_quality.py`):**
  - Single-active SCD2 invariant assertion.
  - Closed temporal interval validity (`valid_from < valid_to`).
  - Referential integrity (zero orphan transactions across dimensions).
  - Metric completeness (positive non-null transaction amounts).
- **Integration Tests (`test_pipeline_integration.py`):**
  - Multi-batch transactional processing.
  - Idempotency via checksum matching.
  - Atomic failure rollback and error logging in `batch_log`.
  - Gold analytical views verification (PIT join, fraud detection, Customer 360).

---

## ⚠️ Limitations & Scope

To maintain engineering transparency, this project acknowledges the following boundaries:
1. **Single-Node Relational Database:** Chronos runs on PostgreSQL 16. It is designed for single-node relational warehouse workloads and does not provide MPP distributed shuffle capabilities found in Snowflake, BigQuery, or Amazon Redshift.
2. **Batch Processing Paradigm:** Ingestion is structured in micro-batches (CSV source extracts with SHA-256 lineage tracking). It is not an event streaming engine (e.g., Apache Flink or Kafka Streams).
3. **Synthetic Banking Workloads:** Datasets are produced using a deterministic synthetic generator adhering to real-world banking schemas and relocation probabilities, rather than proprietary bank transaction logs.
4. **Local Network Sockets:** Measured benchmarks reflect Docker containerized networking on Apple Silicon M1; cross-datacenter or cloud network latency will introduce additional roundtrip latency.
