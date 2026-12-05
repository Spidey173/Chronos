"""
Chronos - Bronze Ingestion Engine
Loads raw source extracts into staging tables with lineage metadata.
Uses psycopg.sql.Identifier for safe dynamic SQL identifier composition.
PostgreSQL 16 Compatible.
"""

import csv
import os
import sys
from datetime import datetime

from psycopg import sql

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from src.db import get_connection

BRONZE_DIR = os.path.join(BASE_DIR, "data", "bronze")


def build_insert_query(table_name: str, columns: list[str]) -> sql.Composed:
    """
    Safely composes a parameterized INSERT statement using psycopg.sql.Identifier
    for table and column names and psycopg.sql.Placeholder for bound values.
    """
    if not table_name or not isinstance(table_name, str):
        raise ValueError("table_name must be a non-empty string")
    if not columns:
        raise ValueError("columns must be a non-empty list")
    return sql.SQL("INSERT INTO {table} ({cols}) VALUES ({vals})").format(
        table=sql.Identifier(table_name),
        cols=sql.SQL(", ").join(sql.Identifier(col) for col in columns),
        vals=sql.SQL(", ").join(sql.Placeholder() for _ in columns),
    )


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
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    data_to_insert = [[row[col] for col in fields] + [batch_name, now_str] for row in rows]

    query = build_insert_query(table_name, fields_with_meta)
    cursor.executemany(query, data_to_insert)
    return len(rows)


def ingest_batch(batch_name, cursor=None, bronze_dir=None):
    base_dir = bronze_dir or BRONZE_DIR
    batch_path = os.path.join(base_dir, batch_name)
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
