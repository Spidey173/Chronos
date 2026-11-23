"""
Integration Tests for Chronos End-to-End Pipeline.
Validates multi-batch processing, transactional idempotency, failure rollback,
and Gold analytical layer views against PostgreSQL 16.
"""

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
    """Verifies fraud geo-mismatch view accurately flags anomalous transactions."""
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT transaction_id, customer_id, transaction_location, registered_city_at_txn_time, risk_classification
            FROM view_fraud_geo_mismatch_alerts
            WHERE transaction_id = 'TXN20260520999';
        """)
        row = cur.fetchone()
        assert row is not None
        # ₹80,000 withdrawal in Kolkata while active in Bangalore
        assert row[2] == "Kolkata"
        assert row[3] == "Bangalore"
        assert row[4] == "HIGH_RISK_GEO_MISMATCH"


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
        assert row[3] == "Bangalore"  # Current active communication city
        assert row[4] >= 1
        assert row[5] >= 3
