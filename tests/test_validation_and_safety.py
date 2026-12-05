"""
Unit & Integration Tests for Calendar-Aware Timestamp Validation,
Deterministic Duplicate Upserts, Executive Mart Privacy, and Safe SQL Identifiers.
"""

import os

import pytest
from psycopg import sql

from src.analytics.generate_gold_reports import build_export_query
from src.ingestion.ingest_bronze import build_insert_query
from src.transforms.scd2_engine import (
    normalize_geo_field,
    process_accounts,
    process_customers,
    process_transactions,
    validate_transaction_timestamp,
)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


# ---------------------------------------------------------------------------
# 1. Calendar-Aware Timestamp Validation (Pure Python Unit Tests)
# ---------------------------------------------------------------------------


def test_timestamp_valid_standard():
    ok, err, norm = validate_transaction_timestamp("2025-05-15 14:30:45")
    assert ok is True
    assert err is None
    assert norm == "2025-05-15 14:30:45"


def test_timestamp_valid_leap_year():
    ok, err, norm = validate_transaction_timestamp("2024-02-29 12:00:00")
    assert ok is True
    assert err is None
    assert norm == "2024-02-29 12:00:00"


def test_timestamp_invalid_leap_year():
    ok, err, norm = validate_transaction_timestamp("2025-02-29 12:00:00")
    assert ok is False
    assert err == "INVALID_CALENDAR_DATE"
    assert norm is None


def test_timestamp_february_30_rejected():
    ok, err, norm = validate_transaction_timestamp("2025-02-30 10:15:00")
    assert ok is False
    assert err == "INVALID_CALENDAR_DATE"
    assert norm is None


def test_timestamp_invalid_month_rejected():
    ok, err, norm = validate_transaction_timestamp("2025-13-01 10:00:00")
    assert ok is False
    assert err == "INVALID_CALENDAR_DATE"
    assert norm is None


def test_timestamp_invalid_day_rejected():
    ok, err, norm = validate_transaction_timestamp("2025-04-31 10:00:00")
    assert ok is False
    assert err == "INVALID_CALENDAR_DATE"
    assert norm is None


@pytest.mark.parametrize(
    "bad_ts",
    [
        "15-05-2025 10:00:00",
        "2025/05/15 10:00:00",
        "not-a-timestamp",
        "2025-05-15 99:99",
    ],
)
def test_timestamp_invalid_format_rejected(bad_ts):
    ok, err, norm = validate_transaction_timestamp(bad_ts)
    assert ok is False
    assert err == "INVALID_TXN_TIMESTAMP_FORMAT"
    assert norm is None


def test_timestamp_valid_with_timezone_offset():
    # +05:30 converted cleanly to UTC naive timestamp
    ok, err, norm = validate_transaction_timestamp("2025-05-15T14:30:00+05:30")
    assert ok is True
    assert err is None
    assert norm == "2025-05-15 09:00:00"

    ok_z, err_z, norm_z = validate_transaction_timestamp("2025-05-15T09:00:00Z")
    assert ok_z is True
    assert err_z is None
    assert norm_z == "2025-05-15 09:00:00"


def test_timestamp_null_or_blank_rejected():
    for val in (None, "", "   "):
        ok, err, norm = validate_transaction_timestamp(val)
        assert ok is False
        assert err == "NULL_TXN_TIMESTAMP"
        assert norm is None


# ---------------------------------------------------------------------------
# 2. Safe Dynamic SQL Identifier Composition (Pure Python Unit Tests)
# ---------------------------------------------------------------------------


def test_build_export_query_uses_safe_identifier():
    query = build_export_query("view_customer_360_mart")
    assert isinstance(query, sql.Composed)
    rendered = query.as_string()
    assert rendered == 'SELECT * FROM "view_customer_360_mart";'

    # Malicious identifier is safely quoted as an identifier, never interpolated raw
    injected = build_export_query("x; DROP TABLE dim_customers; --")
    rendered_inj = injected.as_string()
    assert rendered_inj == 'SELECT * FROM "x; DROP TABLE dim_customers; --";'


def test_build_insert_query_uses_safe_identifiers_and_placeholders():
    query = build_insert_query("stg_raw_customers", ["customer_id", "first_name", "_source_batch"])
    assert isinstance(query, sql.Composed)
    rendered = query.as_string()
    assert (
        rendered
        == 'INSERT INTO "stg_raw_customers" ("customer_id", "first_name", "_source_batch") '
        "VALUES (%s, %s, %s)"
    )


def test_build_queries_reject_empty_inputs():
    with pytest.raises(ValueError):
        build_export_query("")
    with pytest.raises(ValueError):
        build_insert_query("", ["col1"])
    with pytest.raises(ValueError):
        build_insert_query("tbl", [])


# ---------------------------------------------------------------------------
# 3. Executive Mart Privacy & Geo Standardization (Pure Python Unit Tests)
# ---------------------------------------------------------------------------


def test_customer_360_sql_omits_contact_pii():
    gold_sql_path = os.path.join(BASE_DIR, "sql", "03_gold_queries.sql")
    with open(gold_sql_path, "r", encoding="utf-8") as f:
        gold_sql = f.read()

    c360_sql = gold_sql.split("CREATE OR REPLACE VIEW view_customer_360_mart AS")[1]
    assert "c.email" not in c360_sql
    assert "c.phone" not in c360_sql
    assert "total_transferred" in c360_sql


def test_geo_normalization_edge_cases():
    assert normalize_geo_field("  new delhi  ") == "Delhi"
    assert normalize_geo_field("NEW DELHI") == "Delhi"
    assert normalize_geo_field("  bAnGaLoRe ") == "Bangalore"
    assert normalize_geo_field("Bengaluru") == "Bangalore"
    assert normalize_geo_field("Mysore") == "Mysuru"
    assert normalize_geo_field("Maharastra") == "Maharashtra"
    assert normalize_geo_field("Telengana") == "Telangana"
    assert normalize_geo_field("Tamilnadu") == "Tamil Nadu"
    assert normalize_geo_field(None) == "UNKNOWN"
    assert normalize_geo_field(float("nan")) == "UNKNOWN"
    assert normalize_geo_field("") == "UNKNOWN"


# ---------------------------------------------------------------------------
# 4. PostgreSQL Integration Tests: Duplicate Upserts & Impossible Calendar Dates
# ---------------------------------------------------------------------------


def test_duplicate_customer_upsert_retains_latest_record(db_cursor):
    """Verifies duplicate customer_id rows in one batch do not fail ON CONFLICT and retain latest."""
    batch = "test_batch_dup_cust"
    db_cursor.execute("""
        INSERT INTO stg_raw_customers (
            customer_id, first_name, last_name, email, phone, date_of_birth, kyc_status, feed_timestamp, _source_batch
        ) VALUES
            ('C_DUP_1', 'OldName', 'Sharma', 'dup1@bank.in', '+91-9000000901', '1990-01-01', 'PENDING',  '2025-01-01 09:00:00', 'test_batch_dup_cust'),
            ('C_DUP_1', 'NewName', 'Sharma', 'dup1@bank.in', '+91-9000000901', '1990-01-01', 'VERIFIED', '2025-01-02 15:30:00', 'test_batch_dup_cust');
    """)

    process_customers(db_cursor, batch)

    db_cursor.execute("""
        SELECT first_name, kyc_status FROM dim_customers WHERE customer_id = 'C_DUP_1';
    """)
    row = db_cursor.fetchone()
    assert row == ("NewName", "VERIFIED")


def test_duplicate_account_upsert_retains_latest_record(db_cursor):
    """Verifies duplicate account_id rows in one batch do not fail ON CONFLICT and retain latest."""
    batch = "test_batch_dup_acc"
    db_cursor.execute("""
        INSERT INTO dim_customers (customer_id, first_name, last_name, email, phone, date_of_birth)
        VALUES ('C_DUP_ACC', 'Acct', 'Owner', 'dupacc@bank.in', '+91-9000000902', '1990-01-01');

        INSERT INTO stg_raw_accounts (
            account_id, customer_id, account_type, account_status, opened_date, branch_code, _source_batch
        ) VALUES
            ('ACC_DUP_1', 'C_DUP_ACC', 'SAVINGS', 'ACTIVE', '2024-01-01', 'BLR-01', 'test_batch_dup_acc'),
            ('ACC_DUP_1', 'C_DUP_ACC', 'SAVINGS', 'FROZEN', '2025-06-01', 'BLR-01', 'test_batch_dup_acc');
    """)

    process_accounts(db_cursor, batch)

    db_cursor.execute("""
        SELECT account_status, opened_date FROM dim_accounts WHERE account_id = 'ACC_DUP_1';
    """)
    row = db_cursor.fetchone()
    assert row[0] == "FROZEN"
    assert str(row[1]) == "2025-06-01"


def test_impossible_calendar_date_quarantined_without_crashing_batch(db_cursor):
    """Verifies 2025-02-30 is quarantined with INVALID_CALENDAR_DATE while valid rows succeed."""
    batch = "test_batch_bad_cal_date"
    db_cursor.execute("""
        INSERT INTO dim_customers (customer_id, first_name, last_name, email, phone, date_of_birth)
        VALUES ('C_CAL_1', 'Cal', 'Test', 'cal@bank.in', '+91-9000000903', '1990-01-01');

        INSERT INTO dim_accounts (account_id, customer_id, account_type, account_status, opened_date, branch_code)
        VALUES ('ACC_CAL_1', 'C_CAL_1', 'SAVINGS', 'ACTIVE', '2024-01-01', 'DEL-01');

        INSERT INTO stg_raw_transactions (
            transaction_id, account_id, customer_id, txn_type, amount, currency, merchant_city, channel, txn_timestamp, _source_batch
        ) VALUES
            ('TXN_CAL_OK',   'ACC_CAL_1', 'C_CAL_1', 'DEPOSIT', '1000.00', 'INR', 'Delhi', 'UPI', '2024-02-29 12:00:00',       'test_batch_bad_cal_date'),
            ('TXN_CAL_TZ',   'ACC_CAL_1', 'C_CAL_1', 'DEPOSIT', '1500.00', 'INR', 'Delhi', 'UPI', '2025-05-15T14:30:00+05:30', 'test_batch_bad_cal_date'),
            ('TXN_CAL_FEB30','ACC_CAL_1', 'C_CAL_1', 'DEPOSIT', '2000.00', 'INR', 'Delhi', 'UPI', '2025-02-30 10:00:00',       'test_batch_bad_cal_date');
    """)

    valid_cnt, quarantined_cnt = process_transactions(db_cursor, batch)
    assert valid_cnt == 2
    assert quarantined_cnt == 1

    db_cursor.execute(
        """
        SELECT transaction_id, rejection_reason
        FROM fact_transactions_quarantine
        WHERE _source_batch = %s;
    """,
        (batch,),
    )
    assert db_cursor.fetchall() == [("TXN_CAL_FEB30", "INVALID_CALENDAR_DATE")]
