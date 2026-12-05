"""
Automated Data Quality & Warehouse Integrity Test Suite.
Verifies critical invariant rules across PostgreSQL 16 Silver and Gold layers,
including transaction row-count reconciliation and duplicate detection.
"""

from src.quality.data_quality_tests import (
    test_fact_completeness as check_fact_completeness,
)
from src.quality.data_quality_tests import (
    test_referential_integrity as check_referential_integrity,
)
from src.quality.data_quality_tests import (
    test_single_active_scd2 as check_single_active_scd2,
)
from src.quality.data_quality_tests import (
    test_temporal_window_validity as check_temporal_window_validity,
)
from src.quality.data_quality_tests import (
    test_transaction_row_count_reconciliation as check_txn_reconciliation,
)
from src.transforms.scd2_engine import process_transactions


def test_scd2_single_active_uniqueness(db_cursor):
    """TEST 1: Ensures each customer entity has at most ONE active record per address_type."""
    res = check_single_active_scd2(db_cursor)
    assert res["passed"] is True, f"Single-active invariant failed: {res['details']}"


def test_scd2_temporal_window_validity(db_cursor):
    """TEST 2: Asserts valid_from < valid_to for all closed historical versions."""
    res = check_temporal_window_validity(db_cursor)
    assert res["passed"] is True, f"Temporal range validity failed: {res['details']}"


def test_fact_referential_integrity(db_cursor):
    """TEST 3: Asserts zero orphan transactions (100% foreign key referential integrity)."""
    res = check_referential_integrity(db_cursor)
    assert res["passed"] is True, f"Referential integrity failed: {res['details']}"


def test_fact_completeness_and_validity(db_cursor):
    """TEST 4: Guarantees transaction fact table contains positive amounts and non-null timestamps."""
    res = check_fact_completeness(db_cursor)
    assert res["passed"] is True, f"Fact completeness failed: {res['details']}"


def test_reconciliation_passes_with_quarantined_and_missing_address(db_cursor):
    """
    TEST 5a: Verifies reconciliation passes when valid transactions (including one with
    no customer address -> UNKNOWN city) land in fact_transactions and invalid transactions
    land in fact_transactions_quarantine.
    """
    db_cursor.execute("""
        TRUNCATE TABLE fact_transactions_quarantine, fact_transactions, stg_raw_transactions CASCADE;

        INSERT INTO dim_customers (customer_id, first_name, last_name, email, phone, date_of_birth)
        VALUES ('C_REC_1', 'Riya', 'Iyer', 'riya.rec@bank.in', '+91-9000000100', '1992-05-10')
        ON CONFLICT (customer_id) DO NOTHING;

        INSERT INTO dim_accounts (account_id, customer_id, account_type, account_status, opened_date, branch_code)
        VALUES ('ACC_REC_1', 'C_REC_1', 'SAVINGS', 'ACTIVE', '2024-01-01', 'BLR-01')
        ON CONFLICT (account_id) DO NOTHING;

        INSERT INTO stg_raw_transactions (
            transaction_id, account_id, customer_id, txn_type, amount, currency,
            merchant_city, channel, txn_timestamp, _source_batch
        ) VALUES
            ('TXN_REC_OK',  'ACC_REC_1', 'C_REC_1', 'DEPOSIT', 1500.00, 'INR', 'Bangalore', 'BRANCH', '2025-01-15 10:00:00', 'batch_rec'),
            ('TXN_REC_NEG', 'ACC_REC_1', 'C_REC_1', 'DEPOSIT', -500.00, 'INR', 'Bangalore', 'BRANCH', '2025-01-15 11:00:00', 'batch_rec'),
            ('TXN_REC_DUP', 'ACC_REC_1', 'C_REC_1', 'DEPOSIT',  750.00, 'INR', 'Bangalore', 'BRANCH', '2025-01-15 12:00:00', 'batch_rec'),
            ('TXN_REC_DUP', 'ACC_REC_1', 'C_REC_1', 'DEPOSIT',  750.00, 'INR', 'Bangalore', 'BRANCH', '2025-01-15 12:00:00', 'batch_rec');
    """)

    valid_cnt, quarantined_cnt = process_transactions(db_cursor, "batch_rec")
    assert valid_cnt == 2
    assert quarantined_cnt == 2

    res = check_txn_reconciliation(db_cursor)
    assert res["passed"] is True, f"Expected reconciliation to pass: {res['details']}"
    assert res["metrics"]["staged_count"] == 4
    assert res["metrics"]["fact_count"] == 2
    assert res["metrics"]["quarantined_count"] == 2
    assert res["metrics"]["pit_view_count"] == 2


def test_reconciliation_detects_unexpected_missing_transaction(db_cursor):
    """TEST 5b: Verifies reconciliation fails with a clear message if staged rows silently disappear."""
    db_cursor.execute("""
        TRUNCATE TABLE fact_transactions_quarantine, fact_transactions, stg_raw_transactions CASCADE;

        INSERT INTO stg_raw_transactions (
            transaction_id, account_id, customer_id, txn_type, amount, currency,
            merchant_city, channel, txn_timestamp, _source_batch
        ) VALUES
            ('TXN_MISSING_1', 'ACC_X', 'C_X', 'DEPOSIT', '1000.00', 'INR', 'Mumbai', 'BRANCH', '2025-01-15 10:00:00', 'batch_gap');
    """)

    res = check_txn_reconciliation(db_cursor)
    assert res["passed"] is False
    assert "Staging-to-Silver mismatch" in res["details"]
    assert res["metrics"]["unexplained_diff"] == 1
