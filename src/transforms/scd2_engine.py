"""
Chronos - Silver Layer Transformation & SCD Type 2 Engine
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
    """Processes customer records using SCD Type 1 (in-place update)."""
    sql = """
    INSERT INTO dim_customers (
        customer_id, first_name, last_name, email, phone, date_of_birth, kyc_status
    )
    SELECT 
        customer_id, first_name, last_name, email, phone, CAST(date_of_birth AS DATE), kyc_status
    FROM stg_raw_customers
    WHERE _source_batch = %s
    ON CONFLICT(customer_id) DO UPDATE SET
        email = EXCLUDED.email,
        phone = EXCLUDED.phone,
        kyc_status = EXCLUDED.kyc_status;
    """
    cursor.execute(sql, (batch_name,))
    print("  [*] dim_customers: Processed customer records.")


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
    Executes the SCD Type 2 logic for dim_customer_addresses.
    Detects if an active address for a customer and address_type has changed.
    """
    cursor.execute(
        """
        SELECT customer_id, address_id, address_type, effective_date
        FROM stg_raw_addresses
        WHERE _source_batch = %s;
    """,
        (batch_name,),
    )
    incoming_addresses = cursor.fetchall()

    expired_count = 0
    new_version_count = 0

    for cust_id, addr_id, addr_type, eff_date in incoming_addresses:
        cursor.execute(
            """
            SELECT customer_address_id, address_id, valid_from
            FROM dim_customer_addresses
            WHERE customer_id = %s AND address_type = %s AND is_current = TRUE;
        """,
            (cust_id, addr_type),
        )
        current_active = cursor.fetchone()

        if current_active is None:
            # Case 1: First time registered -> Insert fresh active record
            cursor.execute(
                """
                INSERT INTO dim_customer_addresses (
                    customer_id, address_id, address_type, valid_from, valid_to, is_current
                ) VALUES (%s, %s, %s, CAST(%s AS TIMESTAMP), NULL, TRUE);
            """,
                (cust_id, addr_id, addr_type, eff_date),
            )
            new_version_count += 1
        elif current_active[1] != addr_id:
            # Case 2: Address changed
            prev_surrogate_key = current_active[0]
            cursor.execute(
                """
                UPDATE dim_customer_addresses
                SET is_current = FALSE, valid_to = CAST(%s AS TIMESTAMP)
                WHERE customer_address_id = %s;
            """,
                (eff_date, prev_surrogate_key),
            )
            expired_count += 1

            cursor.execute(
                """
                INSERT INTO dim_customer_addresses (
                    customer_id, address_id, address_type, valid_from, valid_to, is_current
                ) VALUES (%s, %s, %s, CAST(%s AS TIMESTAMP), NULL, TRUE);
            """,
                (cust_id, addr_id, addr_type, eff_date),
            )
            new_version_count += 1
            print(
                f"      -> [SCD2 EVENT] Customer {cust_id} ({addr_type}) changed address: {current_active[1]} -> {addr_id}"
            )
        else:
            # Case 3: Same address already active
            pass

    print(
        f"  [*] dim_customer_addresses (SCD2): {new_version_count} inserted, {expired_count} expired."
    )


def process_accounts(cursor, batch_name):
    """Processes bank accounts."""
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

    # Count total records in silver tables for this batch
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
