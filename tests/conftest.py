"""
Pytest configuration and shared fixtures for Chronos test suite.
Supports testing against PostgreSQL 16 docker-compose service or container.
"""

import os
import sys

import pytest

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from src.db import get_connection


@pytest.fixture(scope="session")
def init_test_db():
    """Initializes the PostgreSQL database schema once per test session."""
    ddl_path = os.path.join(BASE_DIR, "sql", "01_ddl_schema.sql")
    views_path = os.path.join(BASE_DIR, "sql", "03_gold_queries.sql")

    with open(ddl_path, "r", encoding="utf-8") as f:
        ddl_sql = f.read()
    with open(views_path, "r", encoding="utf-8") as f:
        views_sql = f.read()

    from src.ingestion.ingest_bronze import init_staging_tables

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                DROP VIEW IF EXISTS view_customer_360_mart CASCADE;
                DROP VIEW IF EXISTS view_fraud_geo_mismatch_alerts CASCADE;
                DROP VIEW IF EXISTS view_point_in_time_transactions CASCADE;
                DROP TABLE IF EXISTS fact_transactions_quarantine CASCADE;
                DROP TABLE IF EXISTS fact_transactions CASCADE;
                DROP TABLE IF EXISTS dim_accounts CASCADE;
                DROP TABLE IF EXISTS dim_customer_addresses CASCADE;
                DROP TABLE IF EXISTS dim_addresses CASCADE;
                DROP TABLE IF EXISTS dim_customers CASCADE;
                DROP TABLE IF EXISTS batch_log CASCADE;
                DROP TABLE IF EXISTS stg_raw_transactions CASCADE;
                DROP TABLE IF EXISTS stg_raw_accounts CASCADE;
                DROP TABLE IF EXISTS stg_raw_addresses CASCADE;
                DROP TABLE IF EXISTS stg_raw_customers CASCADE;
            """)
            cur.execute(ddl_sql)
            cur.execute(views_sql)
            init_staging_tables(cur)
        conn.commit()
    yield


@pytest.fixture
def db_conn(init_test_db):
    """Provides a fresh database connection."""
    conn = get_connection(autocommit=False)
    yield conn
    conn.close()


@pytest.fixture
def db_cursor(db_conn):
    """Provides a cursor wrapped in an isolated transaction that rolls back after each test."""
    cursor = db_conn.cursor()
    yield cursor
    db_conn.rollback()
    cursor.close()


@pytest.fixture
def cursor(db_cursor):
    """Alias for db_cursor to support direct data quality check functions."""
    return db_cursor
