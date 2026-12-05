-- ==============================================================================
-- CHRONOS RETAIL: AUTHORITATIVE RETAIL DATA WAREHOUSE & GOLD ANALYTICAL VIEWS
-- Domain: Omnichannel Retail / E-Commerce Sales, Data Quality & Customer 360
-- Privacy: Direct contact PII (email, phone, customer_name) is intentionally
--          omitted from all Gold executive views.
-- PostgreSQL 16 Compatible
-- ==============================================================================

CREATE TABLE IF NOT EXISTS fact_retail_orders (
    record_id           VARCHAR(32) PRIMARY KEY,
    order_id            VARCHAR(32) NOT NULL,
    order_timestamp     TIMESTAMP NOT NULL,
    store_id            VARCHAR(16) NOT NULL,
    store_name          VARCHAR(128) NOT NULL,
    city                VARCHAR(64) NOT NULL,
    state               VARCHAR(64) NOT NULL,
    customer_id         VARCHAR(32) NOT NULL,
    loyalty_tier        VARCHAR(32) NOT NULL,
    product_id          VARCHAR(32) NOT NULL,
    product_name        VARCHAR(128) NOT NULL,
    category            VARCHAR(64) NOT NULL,
    brand               VARCHAR(64) NOT NULL,
    quantity            INTEGER NOT NULL CHECK (quantity > 0),
    unit_price_inr      DECIMAL(12, 2),
    gross_sales_inr     DECIMAL(14, 2),
    discount_amount_inr DECIMAL(14, 2) DEFAULT 0,
    tax_amount_inr      DECIMAL(14, 2) DEFAULT 0,
    net_sales_inr       DECIMAL(14, 2) NOT NULL CHECK (net_sales_inr > 0),
    cost_amount_inr     DECIMAL(14, 2),
    profit_inr          DECIMAL(14, 2),
    payment_method      VARCHAR(32) NOT NULL,
    payment_status      VARCHAR(32) NOT NULL,
    sales_channel       VARCHAR(32) NOT NULL,
    order_status        VARCHAR(32) NOT NULL,
    return_flag         VARCHAR(16) NOT NULL,
    source_batch        VARCHAR(64) NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_retail_orders_customer_ts
ON fact_retail_orders (customer_id, order_timestamp);

CREATE INDEX IF NOT EXISTS idx_retail_orders_city_channel
ON fact_retail_orders (city, sales_channel);

CREATE TABLE IF NOT EXISTS fact_retail_quarantine (
    quarantine_id       BIGSERIAL PRIMARY KEY,
    record_id           VARCHAR(64),
    order_id            VARCHAR(64),
    customer_id         VARCHAR(64),
    raw_order_date      VARCHAR(64),
    raw_order_time      VARCHAR(64),
    raw_net_sales_inr   VARCHAR(64),
    raw_quantity        VARCHAR(64),
    assigned_batch      VARCHAR(64) NOT NULL,
    rejection_reason    TEXT NOT NULL,
    _quarantined_at     TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ------------------------------------------------------------------------------
-- 1. PRIVACY-CONSCIOUS RETAIL CUSTOMER 360 EXECUTIVE MART (16 Columns, Zero PII)
-- Uses stable customer_id only (no email, phone, or full name exposed).
-- ------------------------------------------------------------------------------
CREATE OR REPLACE VIEW view_retail_customer_360 AS
WITH customer_orders AS (
    SELECT
        customer_id,
        MODE() WITHIN GROUP (ORDER BY loyalty_tier) AS loyalty_tier,
        MODE() WITHIN GROUP (ORDER BY city) AS primary_city,
        MODE() WITHIN GROUP (ORDER BY state) AS primary_state,
        COUNT(DISTINCT order_id) AS total_orders,
        COUNT(record_id) AS total_line_items,
        COUNT(DISTINCT CASE WHEN order_status = 'Completed' THEN order_id END) AS completed_orders,
        COUNT(DISTINCT CASE WHEN order_status = 'Cancelled' THEN order_id END) AS cancelled_orders,
        COUNT(DISTINCT CASE WHEN return_flag = 'Yes' OR order_status = 'Returned' THEN order_id END) AS returned_orders,
        SUM(quantity) AS total_units,
        ROUND(SUM(net_sales_inr), 2) AS total_net_sales_inr,
        ROUND(COALESCE(SUM(profit_inr), 0), 2) AS total_profit_inr,
        MIN(order_timestamp)::DATE AS first_order_date,
        MAX(order_timestamp)::DATE AS last_order_date
    FROM fact_retail_orders
    GROUP BY customer_id
)
SELECT
    customer_id,
    loyalty_tier,
    primary_city,
    primary_state,
    total_orders,
    total_line_items,
    completed_orders,
    cancelled_orders,
    returned_orders,
    total_units,
    total_net_sales_inr,
    total_profit_inr,
    ROUND(total_net_sales_inr / NULLIF(total_orders, 0), 2) AS avg_order_value_inr,
    (total_orders > 1) AS is_repeat_customer,
    first_order_date,
    last_order_date
FROM customer_orders;

-- ------------------------------------------------------------------------------
-- 2. CHANNEL & PAYMENT PERFORMANCE MART
-- ------------------------------------------------------------------------------
CREATE OR REPLACE VIEW view_retail_channel_payment_summary AS
SELECT
    sales_channel,
    payment_method,
    COUNT(record_id) AS line_items,
    COUNT(DISTINCT order_id) AS unique_orders,
    ROUND(SUM(net_sales_inr), 2) AS total_net_sales_inr,
    ROUND(AVG(net_sales_inr), 2) AS avg_line_value_inr,
    ROUND(COALESCE(SUM(profit_inr), 0), 2) AS total_profit_inr,
    ROUND(100.0 * SUM(CASE WHEN order_status = 'Cancelled' THEN 1 ELSE 0 END) / COUNT(*), 2) AS cancellation_rate_pct,
    ROUND(100.0 * SUM(CASE WHEN return_flag = 'Yes' OR order_status = 'Returned' THEN 1 ELSE 0 END) / COUNT(*), 2) AS return_rate_pct
FROM fact_retail_orders
GROUP BY sales_channel, payment_method;

-- ------------------------------------------------------------------------------
-- 3. RETAIL OPERATIONAL ANOMALY REVIEW VIEW
-- Flags defensible retail data/operational anomalies for review — explicitly NOT
-- labeled as confirmed fraud without ground-truth fraud labels.
--
-- Classification Precedence (First-Match Semantics):
-- The CASE expression below assigns a single operational_flag per line item
-- using strict first-match precedence in the following priority order:
--   1. OUTLIER_YEAR_TIMESTAMP               (highest priority)
--   2. COMPLETED_ORDER_WITH_FAILED_PAYMENT
--   3. REFUNDED_WITHOUT_RETURN_OR_CANCEL
--   4. HIGH_VALUE_P99_OUTLIER
--   5. NORMAL                               (fallback)
-- When a line item satisfies multiple conditions (for example, both
-- COMPLETED_ORDER_WITH_FAILED_PAYMENT and HIGH_VALUE_P99_OUTLIER), it receives
-- only the highest-priority matching label (COMPLETED_ORDER_WITH_FAILED_PAYMENT).
-- ------------------------------------------------------------------------------
CREATE OR REPLACE VIEW view_retail_operational_anomalies AS
WITH thresholds AS (
    SELECT PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY net_sales_inr) AS p99_net_sales
    FROM fact_retail_orders
)
SELECT
    o.record_id,
    o.order_id,
    o.order_timestamp,
    o.customer_id,
    o.city,
    o.sales_channel,
    o.payment_method,
    o.payment_status,
    o.order_status,
    o.return_flag,
    o.net_sales_inr,
    CASE
        WHEN EXTRACT(YEAR FROM o.order_timestamp) NOT IN (2024, 2025)
            THEN 'OUTLIER_YEAR_TIMESTAMP'
        WHEN o.order_status = 'Completed' AND o.payment_status = 'Failed'
            THEN 'COMPLETED_ORDER_WITH_FAILED_PAYMENT'
        WHEN o.payment_status = 'Refunded' AND o.return_flag = 'No' AND o.order_status <> 'Cancelled'
            THEN 'REFUNDED_WITHOUT_RETURN_OR_CANCEL'
        WHEN o.net_sales_inr >= t.p99_net_sales
            THEN 'HIGH_VALUE_P99_OUTLIER'
        ELSE 'NORMAL'
    END AS operational_flag
FROM fact_retail_orders o
CROSS JOIN thresholds t;
