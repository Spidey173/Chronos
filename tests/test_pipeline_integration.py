"""
Integration Tests for Chronos End-to-End Pipeline.
Validates multi-batch processing, transactional idempotency, failure rollback,
Gold analytical layer views (POS channel logic, Customer 360 fan-out prevention,
LEFT JOIN preservation with UNKNOWN city fallback), and quarantine handling.
"""

from decimal import Decimal

import psycopg
import pytest

from src.db import get_connection
from src.generator.generate_mock_data import generate_batch_1, generate_batch_2
from src.pipeline import process_batch_transactional


@pytest.fixture(scope="module")
def run_initial_batches(init_test_db):
    """Generates mock data and runs Batch 1 and Batch 2 through the pipeline."""
    generate_batch_1()
    generate_batch_2()
    res1 = process_batch_transactional("batch_2024_01_01")
    res2 = process_batch_transactional("batch_2026_05_11")
    return res1, res2


def test_e2e_pipeline_execution(run_initial_batches):
    """Verifies that both batches process successfully and populate warehouse tables."""
    res1, res2 = run_initial_batches
    assert res1["status"] in ("SUCCESS", "SKIPPED")
    assert res2["status"] in ("SUCCESS", "SKIPPED")

    with get_connection() as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM dim_customers;")
        assert cur.fetchone()[0] >= 3

        cur.execute("SELECT COUNT(*) FROM dim_customer_addresses;")
        assert cur.fetchone()[0] >= 5

        cur.execute("SELECT COUNT(*) FROM fact_transactions;")
        assert cur.fetchone()[0] >= 5


def test_pipeline_idempotency(run_initial_batches):
    """Verifies that re-running an already-loaded batch returns SKIPPED and alters nothing."""
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM dim_customer_addresses;")
        count_before = cur.fetchone()[0]

    re_run_res = process_batch_transactional("batch_2024_01_01")
    assert re_run_res["status"] == "SKIPPED"

    with get_connection() as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM dim_customer_addresses;")
        count_after = cur.fetchone()[0]

    assert count_before == count_after, "Idempotent re-run altered warehouse row counts!"


def test_pipeline_transactional_rollback():
    """Verifies that a failure during batch processing triggers a rollback and leaves warehouse clean."""
    import os
    import shutil

    from src.pipeline import BRONZE_DIR

    fail_batch_name = "test_failing_batch"
    bronze_fail_dir = os.path.join(BRONZE_DIR, fail_batch_name)
    os.makedirs(bronze_fail_dir, exist_ok=True)

    # Write a corrupt CSV referencing non-existent customer to trigger Foreign Key violation
    with open(os.path.join(bronze_fail_dir, "raw_accounts.csv"), "w", encoding="utf-8") as f:
        f.write("account_id,customer_id,account_type,account_status,opened_date,branch_code\n")
        f.write("ACC_FAIL_999,C_NONEXISTENT_999,SAVINGS,ACTIVE,2024-01-01,DEL-01\n")

    try:
        with get_connection() as conn, conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM dim_accounts;")
            accounts_before = cur.fetchone()[0]

        with pytest.raises(psycopg.Error):
            process_batch_transactional(fail_batch_name)

        with get_connection() as conn, conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM dim_accounts;")
            accounts_after = cur.fetchone()[0]
            assert accounts_before == accounts_after, "Failed transaction was not rolled back!"

            cur.execute(
                "SELECT status, error_message FROM batch_log WHERE batch_id = %s;",
                (fail_batch_name,),
            )
            row = cur.fetchone()
            assert row is not None
            assert row[0] == "FAILED"
            assert "C_NONEXISTENT_999" in row[1]
    finally:
        if os.path.exists(bronze_fail_dir):
            shutil.rmtree(bronze_fail_dir)


def test_gold_view_point_in_time_transactions(run_initial_batches):
    """Verifies point-in-time enrichment correctly maps historical transaction locations."""
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT transaction_id, customer_id, transaction_location, registered_city_at_txn_time
            FROM view_point_in_time_transactions
            WHERE customer_id = 'C101'
            ORDER BY txn_timestamp ASC;
        """)
        rows = cur.fetchall()
        assert len(rows) >= 3

        # Early 2024 transaction should resolve to Udupi
        t1 = rows[0]
        assert t1[3] == "Udupi"

        # May 2026 transaction should resolve to Bangalore
        t_recent = next(r for r in rows if r[0] == "TXN20260515001")
        assert t_recent[3] == "Bangalore"


def test_gold_view_fraud_geo_mismatch_alerts(run_initial_batches):
    """Verifies fraud geo-mismatch view accurately flags anomalous ATM transactions."""
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT transaction_id, customer_id, transaction_location, registered_city_at_txn_time, risk_classification
            FROM view_fraud_geo_mismatch_alerts
            WHERE transaction_id = 'TXN20260520999';
        """)
        row = cur.fetchone()
        assert row is not None
        assert row[2] == "Kolkata"
        assert row[3] == "Bangalore"
        assert row[4] == "HIGH_RISK_GEO_MISMATCH"


def test_fraud_channel_classification_matrix(db_cursor):
    """
    Task 1 Regression Test: Verifies exact POS/ATM channel classification rules:
    1. ATM transaction in a different city -> HIGH_RISK_GEO_MISMATCH
    2. POS_PURCHASE with channel CARD in a different city -> HIGH_RISK_GEO_MISMATCH
    3. Non-POS transaction (e.g., TRANSFER) with channel CARD in a different city -> NORMAL
    4. POS_PURCHASE with non-CARD channel (e.g., UPI) in a different city -> NORMAL
    5. POS_PURCHASE with channel CARD in the customer's registered city -> NORMAL
    """
    db_cursor.execute("""
        INSERT INTO dim_customers (customer_id, first_name, last_name, email, phone, date_of_birth, kyc_status)
        VALUES ('C_POS_1', 'Asha', 'Menon', 'asha.menon@bank.in', '+91-9000000001', '1991-04-12', 'VERIFIED');

        INSERT INTO dim_addresses (address_id, address_line_1, city, state, pincode)
        VALUES ('A_POS_1', '12 Indiranagar', 'Bangalore', 'Karnataka', '560038');

        INSERT INTO dim_customer_addresses (customer_id, address_id, address_type, valid_from, valid_to, is_current)
        VALUES ('C_POS_1', 'A_POS_1', 'COMMUNICATION', '2024-01-01 00:00:00'::timestamp, NULL, TRUE);

        INSERT INTO dim_accounts (account_id, customer_id, account_type, account_status, opened_date, branch_code)
        VALUES ('ACC_POS_1', 'C_POS_1', 'SAVINGS', 'ACTIVE', '2024-01-01', 'BLR-01');

        INSERT INTO fact_transactions (
            transaction_id, account_id, customer_id, txn_type, amount, currency, merchant_city, channel, txn_timestamp
        ) VALUES
            ('TXN_ATM_MISMATCH',      'ACC_POS_1', 'C_POS_1', 'WITHDRAWAL',   5000.00, 'INR', 'Mumbai',    'ATM',  '2025-02-01 10:00:00'),
            ('TXN_POS_CARD_MISMATCH', 'ACC_POS_1', 'C_POS_1', 'POS_PURCHASE', 2500.00, 'INR', 'Delhi',     'CARD', '2025-02-01 11:00:00'),
            ('TXN_NONPOS_CARD',       'ACC_POS_1', 'C_POS_1', 'TRANSFER',     4000.00, 'INR', 'Delhi',     'CARD', '2025-02-01 12:00:00'),
            ('TXN_POS_UPI_MISMATCH',  'ACC_POS_1', 'C_POS_1', 'POS_PURCHASE', 1800.00, 'INR', 'Chennai',   'UPI',  '2025-02-01 13:00:00'),
            ('TXN_POS_CARD_HOME',     'ACC_POS_1', 'C_POS_1', 'POS_PURCHASE', 1200.00, 'INR', 'Bangalore', 'CARD', '2025-02-01 14:00:00');
    """)

    db_cursor.execute("""
        SELECT transaction_id, risk_classification
        FROM view_fraud_geo_mismatch_alerts
        WHERE customer_id = 'C_POS_1';
    """)
    results = dict(db_cursor.fetchall())

    assert results["TXN_ATM_MISMATCH"] == "HIGH_RISK_GEO_MISMATCH"
    assert results["TXN_POS_CARD_MISMATCH"] == "HIGH_RISK_GEO_MISMATCH"
    assert results["TXN_NONPOS_CARD"] == "NORMAL"
    assert results["TXN_POS_UPI_MISMATCH"] == "NORMAL"
    assert results["TXN_POS_CARD_HOME"] == "NORMAL"


def test_gold_view_customer_360_mart(run_initial_batches):
    """Verifies Customer 360 executive aggregation mart."""
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT customer_id, full_name, kyc_status, current_city, total_accounts, total_transactions
            FROM view_customer_360_mart
            WHERE customer_id = 'C101';
        """)
        row = cur.fetchone()
        assert row is not None
        assert row[1] == "Pruthvi Kumar"
        assert row[3] == "Bangalore"
        assert row[4] >= 1
        assert row[5] >= 3


def test_customer_360_no_fan_out_and_transfer_handling(db_cursor):
    """
    Task 2 Regression Test: Verifies Customer 360 prevents one-to-many fan-out:
    - Multiple accounts do not duplicate customer rows or inflate transaction totals.
    - Multiple transactions do not inflate account counts.
    - Customers without transactions (or accounts) remain in Customer 360 with 0 totals.
    - TRANSFER transactions are counted in total_transactions and tracked in total_transferred.
    """
    db_cursor.execute("""
        INSERT INTO dim_customers (customer_id, first_name, last_name, email, phone, date_of_birth, kyc_status)
        VALUES
            ('C_FAN_1', 'Vikram', 'Patel', 'vikram.fan@bank.in', '+91-9000000010', '1988-06-15', 'VERIFIED'),
            ('C_FAN_2', 'Meera',  'Nair',  'meera.fan@bank.in',  '+91-9000000011', '1993-09-20', 'PENDING');

        INSERT INTO dim_addresses (address_id, address_line_1, city, state, pincode)
        VALUES ('A_FAN_1', '10 MG Road', 'Pune', 'Maharashtra', '411001');

        INSERT INTO dim_customer_addresses (customer_id, address_id, address_type, valid_from, valid_to, is_current)
        VALUES ('C_FAN_1', 'A_FAN_1', 'COMMUNICATION', '2024-01-01 00:00:00'::timestamp, NULL, TRUE);

        -- C_FAN_1 has 3 accounts; C_FAN_2 has 1 account and 0 transactions
        INSERT INTO dim_accounts (account_id, customer_id, account_type, account_status, opened_date, branch_code)
        VALUES
            ('ACC_FAN_1A', 'C_FAN_1', 'SAVINGS',       'ACTIVE', '2024-01-01', 'PUN-01'),
            ('ACC_FAN_1B', 'C_FAN_1', 'CURRENT',       'ACTIVE', '2024-02-01', 'PUN-01'),
            ('ACC_FAN_1C', 'C_FAN_1', 'FIXED_DEPOSIT', 'ACTIVE', '2024-03-01', 'PUN-01'),
            ('ACC_FAN_2A', 'C_FAN_2', 'SAVINGS',       'ACTIVE', '2024-01-01', 'PUN-01');

        -- C_FAN_1 has 4 transactions across accounts: DEPOSIT 10000, WITHDRAWAL 2000, POS_PURCHASE 1500, TRANSFER 3000
        INSERT INTO fact_transactions (
            transaction_id, account_id, customer_id, txn_type, amount, currency, merchant_city, channel, txn_timestamp
        ) VALUES
            ('TXN_FAN_1', 'ACC_FAN_1A', 'C_FAN_1', 'DEPOSIT',      10000.00, 'INR', 'Pune', 'BRANCH',      '2025-01-10 10:00:00'),
            ('TXN_FAN_2', 'ACC_FAN_1A', 'C_FAN_1', 'WITHDRAWAL',    2000.00, 'INR', 'Pune', 'ATM',         '2025-01-11 11:00:00'),
            ('TXN_FAN_3', 'ACC_FAN_1B', 'C_FAN_1', 'POS_PURCHASE',  1500.00, 'INR', 'Pune', 'CARD',        '2025-01-12 12:00:00'),
            ('TXN_FAN_4', 'ACC_FAN_1C', 'C_FAN_1', 'TRANSFER',      3000.00, 'INR', 'Pune', 'NET_BANKING', '2025-01-13 13:00:00');
    """)

    db_cursor.execute("""
        SELECT
            customer_id,
            current_city,
            total_accounts,
            total_transactions,
            total_deposited,
            total_spent_or_withdrawn,
            total_transferred
        FROM view_customer_360_mart
        WHERE customer_id IN ('C_FAN_1', 'C_FAN_2')
        ORDER BY customer_id;
    """)
    rows = db_cursor.fetchall()
    assert len(rows) == 2

    # C_FAN_1: exact counts and sums (NOT multiplied by 3 accounts!)
    c1 = rows[0]
    assert c1[0] == "C_FAN_1"
    assert c1[1] == "Pune"
    assert c1[2] == 3
    assert c1[3] == 4
    assert c1[4] == Decimal("10000.00")
    assert c1[5] == Decimal("3500.00")
    assert c1[6] == Decimal("3000.00")

    # C_FAN_2: preserved despite 0 transactions and missing address (defaults to UNKNOWN)
    c2 = rows[1]
    assert c2[0] == "C_FAN_2"
    assert c2[1] == "UNKNOWN"
    assert c2[2] == 1
    assert c2[3] == 0
    assert c2[4] == Decimal(0)
    assert c2[5] == Decimal(0)
    assert c2[6] == Decimal(0)


def test_point_in_time_preserves_transactions_without_address(db_cursor):
    """
    Task 3 Regression Test: Verifies LEFT JOIN preserves valid financial transactions
    when a customer has no active communication address at txn_timestamp, populating
    registered_city_at_txn_time with 'UNKNOWN' without dropping or duplicating rows.
    """
    db_cursor.execute("""
        INSERT INTO dim_customers (customer_id, first_name, last_name, email, phone, date_of_birth, kyc_status)
        VALUES ('C_NOADDR_1', 'Neha', 'Das', 'neha.noaddr@bank.in', '+91-9000000020', '1994-03-01', 'VERIFIED');

        INSERT INTO dim_accounts (account_id, customer_id, account_type, account_status, opened_date, branch_code)
        VALUES ('ACC_NOADDR_1', 'C_NOADDR_1', 'SAVINGS', 'ACTIVE', '2024-01-01', 'KOL-01');

        INSERT INTO fact_transactions (
            transaction_id, account_id, customer_id, txn_type, amount, currency, merchant_city, channel, txn_timestamp
        ) VALUES (
            'TXN_NOADDR_1', 'ACC_NOADDR_1', 'C_NOADDR_1', 'WITHDRAWAL', 4500.00, 'INR', 'Kolkata', 'ATM', '2025-03-01 09:00:00'
        );
    """)

    db_cursor.execute("""
        SELECT transaction_id, registered_city_at_txn_time, registered_state_at_txn_time
        FROM view_point_in_time_transactions
        WHERE transaction_id = 'TXN_NOADDR_1';
    """)
    rows = db_cursor.fetchall()
    assert len(rows) == 1
    assert rows[0][1] == "UNKNOWN"
    assert rows[0][2] == "UNKNOWN"

    # UNKNOWN registered city should not be falsely classified as a confirmed geo mismatch
    db_cursor.execute("""
        SELECT risk_classification
        FROM view_fraud_geo_mismatch_alerts
        WHERE transaction_id = 'TXN_NOADDR_1';
    """)
    assert db_cursor.fetchone()[0] == "NORMAL"
