"""
Chronos Benchmark Baseline: Row-by-Row Cursor Loop SCD Type 2.
Preserved original implementation for empirical benchmarking and comparative analysis.
"""

import os
import sys

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)


def process_scd2_addresses_row_by_row(cursor, batch_name):
    """
    Executes the original naive row-by-row SCD Type 2 logic for dim_customer_addresses.
    Iterates sequentially through incoming staging rows with individual SELECT, UPDATE, and INSERT queries.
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
            # Case 2: Address changed -> Expire old version, insert new version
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
        else:
            # Case 3: Same address already active (no-op)
            pass

    return new_version_count, expired_count
