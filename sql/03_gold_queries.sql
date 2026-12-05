-- ==============================================================================
-- CHRONOS: GOLD LAYER ANALYTICS & AUDIT MARTS
-- Serving views for Regulatory Compliance, Fraud Detection, and Customer 360
-- PostgreSQL 16 Compatible
-- ==============================================================================

-- ------------------------------------------------------------------------------
-- 1. POINT-IN-TIME TRANSACTION AUDIT VIEW
-- Every financial transaction enriched with the customer's exact physical address
-- at the millisecond the transaction was executed.
-- Uses LEFT JOINs to dim_customer_addresses and dim_addresses so valid financial
-- transactions are never silently dropped when address history is unavailable.
-- Missing registered cities/states default to 'UNKNOWN'.
-- ------------------------------------------------------------------------------
CREATE OR REPLACE VIEW view_point_in_time_transactions AS
SELECT
    t.transaction_id,
    t.txn_timestamp,
    c.customer_id,
    c.first_name || ' ' || c.last_name AS customer_name,
    t.account_id,
    t.txn_type,
    t.amount,
    COALESCE(t.merchant_city, 'UNKNOWN') AS transaction_location,
    t.channel,
    COALESCE(a.city, 'UNKNOWN')          AS registered_city_at_txn_time,
    COALESCE(a.state, 'UNKNOWN')         AS registered_state_at_txn_time,
    a.pincode                            AS registered_pincode_at_txn_time,
    ca.address_type,
    ca.valid_from                        AS address_effective_from,
    ca.valid_to                          AS address_effective_to
FROM fact_transactions t
JOIN dim_customers c
    ON t.customer_id = c.customer_id
LEFT JOIN dim_customer_addresses ca
    ON t.customer_id = ca.customer_id
   AND ca.address_type = 'COMMUNICATION'
   -- The Core Point-in-Time Temporal Range Join:
   AND t.txn_timestamp >= ca.valid_from
   AND (t.txn_timestamp < ca.valid_to OR ca.valid_to IS NULL)
LEFT JOIN dim_addresses a
    ON ca.address_id = a.address_id;


-- ------------------------------------------------------------------------------
-- 2. GEOGRAPHIC ANOMALY & FRAUD ALERT VIEW
-- Identifies transactions where a physical channel (ATM or POS_PURCHASE via CARD)
-- took place in a city different from the customer's active communication address
-- at that exact timestamp. Transactions with an UNKNOWN location or UNKNOWN
-- registered city are not flagged as confirmed geographic mismatches.
-- ------------------------------------------------------------------------------
CREATE OR REPLACE VIEW view_fraud_geo_mismatch_alerts AS
SELECT
    pit.transaction_id,
    pit.txn_timestamp,
    pit.customer_id,
    pit.customer_name,
    pit.amount,
    pit.channel,
    pit.transaction_location,
    pit.registered_city_at_txn_time,
    CASE
        WHEN pit.transaction_location <> pit.registered_city_at_txn_time
             AND pit.transaction_location <> 'UNKNOWN'
             AND pit.registered_city_at_txn_time <> 'UNKNOWN'
             AND (pit.channel = 'ATM' OR (pit.txn_type = 'POS_PURCHASE' AND pit.channel = 'CARD'))
        THEN 'HIGH_RISK_GEO_MISMATCH'
        ELSE 'NORMAL'
    END AS risk_classification
FROM view_point_in_time_transactions pit;


-- ------------------------------------------------------------------------------
-- 3. CUSTOMER 360 COMPREHENSIVE FINANCIAL MART
-- Single pane of glass for account counts, KYC standing, active location, and
-- transaction totals.
-- Uses separate pre-aggregated CTEs (account_summary and transaction_summary)
-- keyed by customer_id to eliminate one-to-many fan-out multiplication.
-- Business definition for TRANSFER:
--   - TRANSFER transactions are included in total_transactions and tracked
--     explicitly in total_transferred so they are neither silently ignored nor
--     conflated with direct spending/cash withdrawals (WITHDRAWAL, POS_PURCHASE).
-- ------------------------------------------------------------------------------
CREATE OR REPLACE VIEW view_customer_360_mart AS
WITH account_summary AS (
    SELECT
        customer_id,
        COUNT(account_id) AS total_accounts
    FROM dim_accounts
    GROUP BY customer_id
),
transaction_summary AS (
    SELECT
        customer_id,
        COUNT(transaction_id) AS total_transactions,
        COALESCE(SUM(CASE WHEN txn_type = 'DEPOSIT' THEN amount ELSE 0 END), 0) AS total_deposited,
        COALESCE(SUM(CASE WHEN txn_type IN ('WITHDRAWAL', 'POS_PURCHASE') THEN amount ELSE 0 END), 0) AS total_spent_or_withdrawn,
        COALESCE(SUM(CASE WHEN txn_type = 'TRANSFER' THEN amount ELSE 0 END), 0) AS total_transferred
    FROM fact_transactions
    GROUP BY customer_id
)
SELECT
    c.customer_id,
    c.first_name || ' ' || c.last_name AS full_name,
    c.kyc_status,
    COALESCE(curr_addr.city, 'UNKNOWN') AS current_city,
    COALESCE(curr_addr.state, 'UNKNOWN') AS current_state,
    COALESCE(acc.total_accounts, 0) AS total_accounts,
    COALESCE(txn.total_transactions, 0) AS total_transactions,
    COALESCE(txn.total_deposited, 0) AS total_deposited,
    COALESCE(txn.total_spent_or_withdrawn, 0) AS total_spent_or_withdrawn,
    COALESCE(txn.total_transferred, 0) AS total_transferred
FROM dim_customers c
LEFT JOIN dim_customer_addresses ca
    ON c.customer_id = ca.customer_id
   AND ca.address_type = 'COMMUNICATION'
   AND ca.is_current = TRUE
LEFT JOIN dim_addresses curr_addr
    ON ca.address_id = curr_addr.address_id
LEFT JOIN account_summary acc
    ON c.customer_id = acc.customer_id
LEFT JOIN transaction_summary txn
    ON c.customer_id = txn.customer_id;
