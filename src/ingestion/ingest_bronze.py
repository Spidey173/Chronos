"""
Chronos - Bronze Ingestion Engine
Loads raw source extracts into staging tables with lineage metadata.
PostgreSQL 16 Compatible.
"""

import csv
import os
import sys
from datetime import datetime

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from src.db import get_connection

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
BRONZE_DIR = os.path.join(BASE_DIR, "data", "bronze")


def init_staging_tables(cursor):
    """Creates staging tables with audit columns in PostgreSQL if they don't already exist."""
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS stg_raw_customers (
        customer_id     VARCHAR(64),
        first_name      VARCHAR(64),
        last_name       VARCHAR(64),
        email           VARCHAR(128),
        phone           VARCHAR(32),
        date_of_birth   VARCHAR(32),
        kyc_status      VARCHAR(32),
        feed_timestamp  VARCHAR(32),
        _source_batch   VARCHAR(64),
        _ingested_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS stg_raw_addresses (
        address_id      VARCHAR(64),
        customer_id     VARCHAR(64),
        address_type    VARCHAR(64),
        address_line_1  VARCHAR(255),
        city            VARCHAR(64),
        state           VARCHAR(64),
        pincode         VARCHAR(32),
        country         VARCHAR(64),
        effective_date  VARCHAR(32),
        _source_batch   VARCHAR(64),
        _ingested_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS stg_raw_accounts (
        account_id      VARCHAR(64),
        customer_id     VARCHAR(64),
        account_type    VARCHAR(64),
        account_status  VARCHAR(64),
        opened_date     VARCHAR(32),
        branch_code     VARCHAR(32),
        _source_batch   VARCHAR(64),
        _ingested_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS stg_raw_transactions (
        transaction_id  VARCHAR(64),
        account_id      VARCHAR(64),
        customer_id     VARCHAR(64),
        txn_type        VARCHAR(32),
        amount          VARCHAR(32),
        currency        VARCHAR(16),
        merchant_city   VARCHAR(64),
        channel         VARCHAR(32),
        txn_timestamp   VARCHAR(32),
        _source_batch   VARCHAR(64),
        _ingested_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """)


def ingest_file(cursor, filepath, table_name, batch_name):
    """Ingests a CSV file into the designated staging table with lineage metadata."""
    if not os.path.exists(filepath):
        return 0

    with open(filepath, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        rows = list(reader)

    if not rows:
        return 0

    fields = list(rows[0].keys())
    fields_with_meta = fields + ["_source_batch", "_ingested_at"]
    placeholders = ", ".join(["%s"] * len(fields_with_meta))
    columns_str = ", ".join(fields_with_meta)

    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    data_to_insert = [[row[col] for col in fields] + [batch_name, now_str] for row in rows]

    sql = f"INSERT INTO {table_name} ({columns_str}) VALUES ({placeholders})"
    cursor.executemany(sql, data_to_insert)
    return len(rows)


def ingest_batch(batch_name, cursor=None):
    batch_path = os.path.join(BRONZE_DIR, batch_name)
    if not os.path.exists(batch_path):
        print(f"[ERROR] Batch directory not found: {batch_path}")
        return 0

    print("\n=======================================================")
    print(f"  Ingesting Bronze Batch: {batch_name}")
    print("=======================================================")

    own_conn = False
    conn = None
    if cursor is None:
        conn = get_connection()
        cursor = conn.cursor()
        own_conn = True

    init_staging_tables(cursor)

    file_mappings = [
        ("raw_customers.csv", "stg_raw_customers"),
        ("raw_addresses.csv", "stg_raw_addresses"),
        ("raw_accounts.csv", "stg_raw_accounts"),
        ("raw_transactions.csv", "stg_raw_transactions"),
    ]

    total_records = 0
    for filename, table_name in file_mappings:
        filepath = os.path.join(batch_path, filename)
        count = ingest_file(cursor, filepath, table_name, batch_name)
        if count > 0:
            print(f"  [+] Loaded {count} rows into {table_name} from {filename}")
            total_records += count

    if own_conn:
        conn.commit()
        cursor.close()
        conn.close()

    print(f"  [SUCCESS] Total {total_records} records staged from {batch_name}.\n")
    return total_records


if __name__ == "__main__":
    target_batch = sys.argv[1] if len(sys.argv) > 1 else "batch_2024_01_01"
    ingest_batch(target_batch)
