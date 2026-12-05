-- ==============================================================================
-- CHRONOS: PRODUCTION SET-BASED SCD TYPE 2 MERGE PATTERNS (SILVER LAYER)
-- High-Performance Relational Transformations (PostgreSQL 16)
-- Single source of truth loaded and executed by src/transforms/scd2_engine.py.
-- ==============================================================================

-- @section: customers
-- ------------------------------------------------------------------------------
-- 1. SCD TYPE 1 MERGE: CUSTOMERS (Deterministic Deduplication + In-Place Overwrite)
-- If a single batch contains multiple rows for the same customer_id, retain the
-- latest record ordered by feed_timestamp DESC, _ingested_at DESC, ctid DESC
-- to avoid PostgreSQL ON CONFLICT cardinality violations.
-- ------------------------------------------------------------------------------
INSERT INTO dim_customers (
    customer_id, first_name, last_name, email, phone, date_of_birth, kyc_status
)
SELECT DISTINCT ON (customer_id)
    customer_id, first_name, last_name, email, phone, CAST(date_of_birth AS DATE), kyc_status
FROM stg_raw_customers
WHERE _source_batch = %(batch_name)s
ORDER BY
    customer_id,
    CAST(NULLIF(TRIM(feed_timestamp), '') AS TIMESTAMP) DESC NULLS LAST,
    _ingested_at DESC,
    ctid DESC
ON CONFLICT(customer_id) DO UPDATE SET
    first_name = EXCLUDED.first_name,
    last_name = EXCLUDED.last_name,
    email = EXCLUDED.email,
    phone = EXCLUDED.phone,
    date_of_birth = EXCLUDED.date_of_birth,
    kyc_status = EXCLUDED.kyc_status;


-- @section: addresses_master
-- ------------------------------------------------------------------------------
-- 2. MASTER ADDRESS CATALOG INSERTION (Deduplicated + Geographic Normalization)
-- Normalization rules:
--   - TRIM leading/trailing whitespace
--   - INITCAP for consistent title casing
--   - Canonicalize city variants: 'New Delhi' -> 'Delhi', 'Bengaluru' -> 'Bangalore',
--     'Mysore' -> 'Mysuru'
--   - Fix common state typos: 'Maharastra' -> 'Maharashtra', 'Telengana' -> 'Telangana',
--     'Tamilnadu' -> 'Tamil Nadu'
--   - Map NULL or blank city/state -> 'UNKNOWN'
-- ------------------------------------------------------------------------------
INSERT INTO dim_addresses (
    address_id, address_line_1, city, state, pincode, country
)
SELECT DISTINCT ON (address_id)
    address_id,
    address_line_1,
    CASE
        WHEN NULLIF(TRIM(city), '') IS NULL THEN 'UNKNOWN'
        WHEN LOWER(TRIM(city)) = 'new delhi' THEN 'Delhi'
        WHEN LOWER(TRIM(city)) = 'bengaluru' THEN 'Bangalore'
        WHEN LOWER(TRIM(city)) = 'mysore' THEN 'Mysuru'
        ELSE INITCAP(TRIM(city))
    END AS city,
    CASE
        WHEN NULLIF(TRIM(state), '') IS NULL THEN 'UNKNOWN'
        WHEN LOWER(TRIM(state)) = 'new delhi' THEN 'Delhi'
        WHEN LOWER(TRIM(state)) = 'maharastra' THEN 'Maharashtra'
        WHEN LOWER(TRIM(state)) = 'telengana' THEN 'Telangana'
        WHEN LOWER(TRIM(state)) = 'tamilnadu' THEN 'Tamil Nadu'
        ELSE INITCAP(TRIM(state))
    END AS state,
    pincode,
    country
FROM stg_raw_addresses
WHERE _source_batch = %(batch_name)s
ORDER BY address_id
ON CONFLICT (address_id) DO NOTHING;


-- @section: scd2_addresses
-- ------------------------------------------------------------------------------
-- 3. SET-BASED SCD TYPE 2 PIPELINE (CUSTOMER ADDRESSES)
-- Replaces O(N) row-by-row cursor iteration with set-based relational operations.
-- ------------------------------------------------------------------------------

DROP TABLE IF EXISTS tmp_filtered_addresses;

DROP TABLE IF EXISTS tmp_incoming_addresses;

-- Step A: Sequence incoming batch records chronologically
CREATE TEMP TABLE tmp_incoming_addresses ON COMMIT DROP AS
WITH ranked AS (
    SELECT
        customer_id,
        address_id,
        address_type,
        CAST(effective_date AS TIMESTAMP) AS effective_date,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id, address_type, CAST(effective_date AS TIMESTAMP)
            ORDER BY address_id
        ) AS rnk
    FROM stg_raw_addresses
    WHERE _source_batch = %(batch_name)s
)
SELECT
    customer_id,
    address_id,
    address_type,
    effective_date,
    LEAD(effective_date) OVER (
        PARTITION BY customer_id, address_type
        ORDER BY effective_date ASC
    ) AS next_batch_date
FROM ranked
WHERE rnk = 1;

-- Step B: Filter out unchanged records (no-ops)
CREATE TEMP TABLE tmp_filtered_addresses ON COMMIT DROP AS
SELECT inc.*
FROM tmp_incoming_addresses inc
WHERE NOT EXISTS (
    SELECT 1
    FROM dim_customer_addresses curr
    WHERE curr.customer_id = inc.customer_id
      AND curr.address_type = inc.address_type
      AND curr.address_id = inc.address_id
      AND inc.effective_date >= curr.valid_from
      AND (inc.effective_date < curr.valid_to OR curr.valid_to IS NULL)
);

-- Step C: Retire superseded current active records
UPDATE dim_customer_addresses curr
SET is_current = FALSE,
    valid_to = min_inc.earliest_eff_date
FROM (
    SELECT
        inc.customer_id,
        inc.address_type,
        MIN(inc.effective_date) AS earliest_eff_date
    FROM tmp_filtered_addresses inc
    JOIN dim_customer_addresses active
      ON active.customer_id = inc.customer_id
     AND active.address_type = inc.address_type
     AND active.is_current = TRUE
     AND inc.effective_date > active.valid_from
    GROUP BY inc.customer_id, inc.address_type
) min_inc
WHERE curr.customer_id = min_inc.customer_id
  AND curr.address_type = min_inc.address_type
  AND curr.is_current = TRUE;

-- Step D: Adjust upper bounds for late-arriving records in closed intervals
UPDATE dim_customer_addresses curr
SET valid_to = inc.effective_date
FROM tmp_filtered_addresses inc
WHERE curr.customer_id = inc.customer_id
  AND curr.address_type = inc.address_type
  AND curr.valid_from < inc.effective_date
  AND curr.valid_to > inc.effective_date
  AND curr.is_current = FALSE;

-- Step E: Insert new versions with exact temporal windows
INSERT INTO dim_customer_addresses (
    customer_id,
    address_id,
    address_type,
    valid_from,
    valid_to,
    is_current
)
SELECT
    inc.customer_id,
    inc.address_id,
    inc.address_type,
    inc.effective_date AS valid_from,
    CASE
        WHEN inc.next_batch_date IS NOT NULL AND next_wh.min_wh_date IS NOT NULL
            THEN LEAST(inc.next_batch_date, next_wh.min_wh_date)
        WHEN inc.next_batch_date IS NOT NULL
            THEN inc.next_batch_date
        WHEN next_wh.min_wh_date IS NOT NULL
            THEN next_wh.min_wh_date
        ELSE NULL
    END AS valid_to,
    CASE
        WHEN inc.next_batch_date IS NULL AND next_wh.min_wh_date IS NULL
            THEN TRUE
        ELSE FALSE
    END AS is_current
FROM tmp_filtered_addresses inc
LEFT JOIN LATERAL (
    SELECT MIN(fwd.valid_from) AS min_wh_date
    FROM dim_customer_addresses fwd
    WHERE fwd.customer_id = inc.customer_id
      AND fwd.address_type = inc.address_type
      AND fwd.valid_from > inc.effective_date
) next_wh ON TRUE;
