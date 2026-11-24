# 📝 Chronos Technical Design Notes & Architecture FAQ

This document provides a concise, plain-English technical reference for the core engineering mechanisms in Chronos.

---

## 1. Closing Old Address Versions with `LEAD` and `ROW_NUMBER`

In a classic row-by-row pipeline, retiring an old address and creating a new one requires multiple roundtrips: querying for the active version, updating it, and inserting the new version.

In Chronos, this is handled in a single set-based SQL operation:

1. **Intra-Batch Sequencing (`tmp_incoming_addresses`):**  
   Incoming staging rows are partitioned by `(customer_id, address_type, effective_date)` with `ROW_NUMBER()` to eliminate accidental intra-batch duplicates.  
   Next, `LEAD(effective_date) OVER (PARTITION BY customer_id, address_type ORDER BY effective_date ASC)` computes `next_batch_date`. This immediately tells us when the *next* relocation happens for this customer within the same batch.

2. **Retiring Active Warehouse Records (`UPDATE ... FROM`):**  
   Instead of looping through rows, the engine executes a set-based update joining the warehouse table to the filtered staging table:
   ```sql
   UPDATE dim_customer_addresses wh
   SET valid_to = inc.min_effective_date,
       is_current = FALSE
   FROM (
       SELECT customer_id, address_type, MIN(effective_date) AS min_effective_date
       FROM tmp_filtered_addresses
       GROUP BY customer_id, address_type
   ) inc
   WHERE wh.customer_id = inc.customer_id
     AND wh.address_type = inc.address_type
     AND wh.is_current = TRUE
     AND wh.valid_from < inc.min_effective_date;
   ```
   All currently active records superseded by incoming data are retired in one disk write.

3. **Inserting New Versions (`INSERT ... SELECT`):**  
   New records are inserted with:
   - `valid_from = inc.effective_date`
   - `valid_to = COALESCE(inc.next_batch_date, next_wh.min_wh_date)`
   - `is_current = (inc.next_batch_date IS NULL AND next_wh.min_wh_date IS NULL)`

---

## 2. Resolving Multiple Changes in the Same Batch

Core banking extracts frequently contain customers who relocated multiple times within the batch period (e.g., a move on May 1st followed by another on May 15th).

* **How It Resolves:** The window function `LEAD(effective_date)` links version $N$ to version $N+1$:
  - Record 1 (May 1st): `valid_from = 2026-05-01`, `valid_to = 2026-05-15`, `is_current = FALSE`
  - Record 2 (May 15th): `valid_from = 2026-05-15`, `valid_to = NULL`, `is_current = TRUE`
* Because `LEAD` operates across all rows in the incoming staging set before any inserts occur, all historical slices are assigned exact start and end timestamps simultaneously.

---

## 3. Handling Late-Arriving and Out-of-Order Records

A common data warehouse challenge is backdated or delayed feeds (e.g., a customer moved in June 2024, but the branch only captured and submitted the change in 2026).

* **The Naive Flaw:** Simply retiring the active 2026 record with the 2024 effective date produces invalid temporal intervals (`valid_from > valid_to`), corrupting the timeline.
* **Chronos Solution:**
  1. The engine checks for future warehouse versions using a lateral join:
     ```sql
     LEFT JOIN LATERAL (
         SELECT MIN(fwd.valid_from) AS min_wh_date
         FROM dim_customer_addresses fwd
         WHERE fwd.customer_id = inc.customer_id
           AND fwd.address_type = inc.address_type
           AND fwd.valid_from > inc.effective_date
     ) next_wh ON TRUE
     ```
  2. If `min_wh_date` is found, the record is known to be a historical backfill.
  3. The late-arriving row is inserted with `valid_to = next_wh.min_wh_date` and `is_current = FALSE`.
  4. The existing active record remains `is_current = TRUE` and its validity window is left completely intact.

---

## 4. Idempotency via SHA-256 Checksums and `batch_log`

Data engineering pipelines frequently encounter duplicate triggers, orchestrator retries, or network timeouts.

* **Batch Fingerprinting:** Before opening a database transaction, Chronos computes a SHA-256 hash over the sorted bytes of all CSV files in the batch directory:
  ```python
  hasher = hashlib.sha256()
  for file in sorted(os.listdir(batch_dir)):
      with open(file, "rb") as f:
          hasher.update(f.read())
  checksum = hasher.hexdigest()
  ```
* **Audit Table (`batch_log`):**  
  Columns: `batch_id`, `checksum`, `status`, `records_staged`, `records_transformed`, `loaded_at`, `completed_at`, `error_message`.
* **Idempotent Skip:** If a batch with the same `batch_id` and `checksum` has status `SUCCESS`, the pipeline exits immediately:
  ```text
  [IDEMPOTENT SKIP] Batch 'batch_2024_01_01' already processed successfully with checksum 8884f8568a...
  ```
  Zero records are read, staged, or written.
* **Failure Isolation & Rollback:**  
  Processing occurs inside a `with conn.transaction()` context. If any step fails (e.g., foreign key violation), PostgreSQL rolls back the entire batch. In an isolated audit connection, the pipeline logs `status = 'FAILED'` along with the exception traceback in `batch_log`.

---

## 5. Storage Engine Invariants (Database Constraints)

Rather than relying purely on application-level logic, Chronos enforces business invariants directly in PostgreSQL:

1. **At Most One Active Address Per Type:**
   ```sql
   CREATE UNIQUE INDEX uq_dim_cust_addr_single_active 
   ON dim_customer_addresses (customer_id, address_type) 
   WHERE is_current = TRUE;
   ```
   PostgreSQL enforces that no two concurrent processes can ever insert two active rows for the same entity.
2. **Valid Temporal Windows:**
   ```sql
   ALTER TABLE dim_customer_addresses 
   ADD CONSTRAINT chk_cust_addr_temporal 
   CHECK (valid_to IS NULL OR valid_from < valid_to);
   ```
   Prevents zero-duration or inverted historical records from ever being persisted.

---

## 6. Known Limitations

1. **Single-Node Relational Storage:** Chronos uses PostgreSQL 16. It is designed for operational data warehouses up to millions of rows, not distributed multi-petabyte MPP architectures (e.g. Snowflake, BigQuery).
2. **Micro-Batch Latency:** Data ingestion is batch-oriented (CSV staging). It is not designed for sub-second event stream processing (e.g., Apache Flink).
3. **Memory Spills at High Batch Volumes:** At 1M rows per batch under standard default `work_mem` (4MB), temporary tables and window sorts spill to container disk, reducing throughput relative to 100k-row batches.
