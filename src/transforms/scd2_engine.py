"""
Chronos - Silver Layer Transformation & Set-Based SCD Type 2 Engine
Processes staged raw data into cleansed Silver dimension & fact tables.
PostgreSQL 16 Compatible.
"""

import os
import sys

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from src.db import get_connection


def process_customers(cursor, batch_name):
    """Processes customer records using SCD Type 1 (set-based in-place upsert)."""
    sql = """
    INSERT INTO dim_customers (
        customer_id, first_name, last_name, email, phone, date_of_birth, kyc_status
    )
    SELECT 
        customer_id, first_name, last_name, email, phone, CAST(date_of_birth AS DATE), kyc_status
    FROM stg_raw_customers
    WHERE _source_batch = %s
    ON CONFLICT(customer_id) DO UPDATE SET
        first_name = EXCLUDED.first_name,
        last_name = EXCLUDED.last_name,
        email = EXCLUDED.email,
        phone = EXCLUDED.phone,
        date_of_birth = EXCLUDED.date_of_birth,
        kyc_status = EXCLUDED.kyc_status;
    """
    cursor.execute(sql, (batch_name,))
    print("  [*] dim_customers: Processed customer records via set-based upsert.")


def process_addresses_master(cursor, batch_name):
    """Inserts unique physical addresses into the master address dimension."""
    sql = """
    INSERT INTO dim_addresses (
        address_id, address_line_1, city, state, pincode, country
    )
    SELECT DISTINCT address_id, address_line_1, city, state, pincode, country
    FROM stg_raw_addresses
    WHERE _source_batch = %s
    ON CONFLICT (address_id) DO NOTHING;
    """
    cursor.execute(sql, (batch_name,))
    print("  [*] dim_addresses: Updated master address catalog.")


def process_scd2_addresses(cursor, batch_name):
    """
    Executes high-performance set-based SCD Type 2 logic for dim_customer_addresses.

    Capabilities:
    1. Unchanged rows: filtered out with no new versions created.
    2. New customers: inserted with is_current=TRUE, valid_to=NULL.
    3. Address changes: expires current active row, inserts new active row.
    4. Multiple changes for one customer in same batch: chained chronologically via window functions.
    5. Late-arriving / out-of-order records: inserts bounded historical interval, leaves current active intact.
    6. DB Constraint: Partial unique index guarantees <= 1 active row per (customer_id, address_type).
    """
    # 1. Staging incoming addresses with intra-batch chronological sequencing
    cursor.execute("DROP TABLE IF EXISTS tmp_filtered_addresses;")
    cursor.execute("DROP TABLE IF EXISTS tmp_incoming_addresses;")
    cursor.execute(
        """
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
            WHERE _source_batch = %s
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
    """,
        (batch_name,),
    )

    # 2. Filter out unchanged records (identical address already effective at this timestamp)
    cursor.execute("""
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
    """)

    # 3. Retire currently active records that are superseded by newer incoming batch records
    cursor.execute("""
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
    """)

    # 4. For late-arriving records that fall into a closed historical range, adjust existing upper bound
    cursor.execute("""
        UPDATE dim_customer_addresses curr
        SET valid_to = inc.effective_date
        FROM tmp_filtered_addresses inc
        WHERE curr.customer_id = inc.customer_id
          AND curr.address_type = inc.address_type
          AND curr.valid_from < inc.effective_date
          AND curr.valid_to > inc.effective_date
          AND curr.is_current = FALSE;
    """)

    # 5. Insert new versions (both current frontier and historical intervals)
    cursor.execute("""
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
    """)

    cursor.execute("SELECT COUNT(*) FROM tmp_filtered_addresses;")
    inserted_count = cursor.fetchone()[0]
    cursor.execute("DROP TABLE IF EXISTS tmp_filtered_addresses;")
    cursor.execute("DROP TABLE IF EXISTS tmp_incoming_addresses;")
    print(
        f"  [*] dim_customer_addresses (Set-Based SCD2): Processed {inserted_count} address transitions."
    )


def process_accounts(cursor, batch_name):
    """Processes bank accounts using SCD Type 1 upsert."""
    sql = """
    INSERT INTO dim_accounts (
        account_id, customer_id, account_type, account_status, opened_date, branch_code
    )
    SELECT account_id, customer_id, account_type, account_status, CAST(opened_date AS DATE), branch_code
    FROM stg_raw_accounts
    WHERE _source_batch = %s
    ON CONFLICT(account_id) DO UPDATE SET
        account_status = EXCLUDED.account_status;
    """
    cursor.execute(sql, (batch_name,))
    print("  [*] dim_accounts: Processed accounts.")


def process_transactions(cursor, batch_name):
    """Appends transactions into fact_transactions."""
    sql = """
    INSERT INTO fact_transactions (
        transaction_id, account_id, customer_id, txn_type, amount, currency, merchant_city, channel, txn_timestamp
    )
    SELECT transaction_id, account_id, customer_id, txn_type, CAST(amount AS DECIMAL(14,2)), currency, merchant_city, channel, CAST(txn_timestamp AS TIMESTAMP)
    FROM stg_raw_transactions
    WHERE _source_batch = %s
    ON CONFLICT (transaction_id) DO NOTHING;
    """
    cursor.execute(sql, (batch_name,))
    print("  [*] fact_transactions: Appended transactions.")


def run_pipeline(batch_name, cursor=None):
    print("\n=======================================================")
    print(f"  Executing Silver Transformation Engine: {batch_name}")
    print("=======================================================")

    own_conn = False
    conn = None
    if cursor is None:
        conn = get_connection()
        cursor = conn.cursor()
        own_conn = True

    process_customers(cursor, batch_name)
    process_addresses_master(cursor, batch_name)
    process_scd2_addresses(cursor, batch_name)
    process_accounts(cursor, batch_name)
    process_transactions(cursor, batch_name)

    # Count total records in staging for this batch
    cursor.execute(
        """
        SELECT 
            (SELECT COUNT(*) FROM stg_raw_customers WHERE _source_batch = %s) +
            (SELECT COUNT(*) FROM stg_raw_addresses WHERE _source_batch = %s) +
            (SELECT COUNT(*) FROM stg_raw_accounts WHERE _source_batch = %s) +
            (SELECT COUNT(*) FROM stg_raw_transactions WHERE _source_batch = %s);
    """,
        (batch_name, batch_name, batch_name, batch_name),
    )
    total_transformed = cursor.fetchone()[0]

    if own_conn:
        conn.commit()
        cursor.close()
        conn.close()

    print(f"  [SUCCESS] Silver layer updated for {batch_name}.\n")
    return total_transformed


if __name__ == "__main__":
    batch = sys.argv[1] if len(sys.argv) > 1 else "batch_2024_01_01"
    run_pipeline(batch)
