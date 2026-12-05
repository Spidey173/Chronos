"""
Chronos - Data Quality & Integrity Test Suite
Automated validation checks ensuring temporal consistency, data reliability,
and end-to-end transaction row-count reconciliation.
PostgreSQL 16 Compatible.
"""

import os
import sys

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from src.db import get_connection


def test_single_active_scd2(cursor):
    """TEST 1: Verify each customer has at most ONE active record per address_type."""
    query = """
    SELECT customer_id, address_type, COUNT(*) as active_count
    FROM dim_customer_addresses
    WHERE is_current = TRUE
    GROUP BY customer_id, address_type
    HAVING COUNT(*) > 1;
    """
    cursor.execute(query)
    violations = cursor.fetchall()
    passed = len(violations) == 0
    return {
        "name": "SCD Type 2 Single-Active Uniqueness",
        "passed": passed,
        "details": f"{len(violations)} violating entities found."
        if not passed
        else "All entities have at most 1 active record.",
    }


def test_temporal_window_validity(cursor):
    """TEST 2: Verify valid_from < valid_to for all closed records."""
    query = """
    SELECT customer_address_id, valid_from, valid_to
    FROM dim_customer_addresses
    WHERE is_current = FALSE AND valid_from >= valid_to;
    """
    cursor.execute(query)
    violations = cursor.fetchall()
    passed = len(violations) == 0
    return {
        "name": "Temporal Validity (valid_from < valid_to)",
        "passed": passed,
        "details": f"{len(violations)} inverted time ranges found."
        if not passed
        else "All retired records have valid chronological windows.",
    }


def test_referential_integrity(cursor):
    """TEST 3: Verify fact_transactions has zero orphan foreign keys."""
    query = """
    SELECT COUNT(*)
    FROM fact_transactions t
    LEFT JOIN dim_customers c ON t.customer_id = c.customer_id
    LEFT JOIN dim_accounts a ON t.account_id = a.account_id
    WHERE c.customer_id IS NULL OR a.account_id IS NULL;
    """
    cursor.execute(query)
    orphan_count = cursor.fetchone()[0]
    passed = orphan_count == 0
    return {
        "name": "Fact-to-Dimension Referential Integrity",
        "passed": passed,
        "details": f"{orphan_count} orphan transactions detected."
        if not passed
        else "Zero orphan transactions. 100% referential integrity.",
    }


def test_fact_completeness(cursor):
    """TEST 4: Check for missing or corrupted transaction values."""
    query = """
    SELECT COUNT(*)
    FROM fact_transactions
    WHERE amount IS NULL OR amount <= 0 OR txn_timestamp IS NULL;
    """
    cursor.execute(query)
    bad_count = cursor.fetchone()[0]
    passed = bad_count == 0
    return {
        "name": "Transaction Fact Completeness",
        "passed": passed,
        "details": f"{bad_count} records with invalid/null values."
        if not passed
        else "All transaction values positive and non-null.",
    }


def test_transaction_row_count_reconciliation(cursor):
    """
    TEST 5: End-to-end transaction row-count reconciliation across Bronze, Silver,
    Quarantine, and Gold Point-in-Time views.

    Checks:
    1. staged_count == fact_count + quarantined_count (no unexplained missing/extra rows).
    2. pit_view_count == fact_count (no silent drops or fan-out in view_point_in_time_transactions).
    3. pit_duplicate_count == 0 (no duplicate transaction_id rows in Gold PIT view).
    """
    cursor.execute("SELECT COUNT(*) FROM stg_raw_transactions;")
    staged_count = cursor.fetchone()[0]

    cursor.execute("SELECT COUNT(*) FROM fact_transactions;")
    fact_count = cursor.fetchone()[0]

    cursor.execute("SELECT COUNT(*) FROM fact_transactions_quarantine;")
    quarantined_count = cursor.fetchone()[0]

    cursor.execute(
        """
        SELECT COUNT(*), COUNT(DISTINCT transaction_id)
        FROM view_point_in_time_transactions;
        """
    )
    pit_view_count, pit_distinct_count = cursor.fetchone()
    pit_duplicate_count = pit_view_count - pit_distinct_count

    unexplained_diff = staged_count - (fact_count + quarantined_count)
    pit_diff = fact_count - pit_view_count

    issues = []
    if unexplained_diff != 0:
        issues.append(
            f"Staging-to-Silver mismatch: staged={staged_count}, fact={fact_count}, "
            f"quarantined={quarantined_count} (unexplained diff={unexplained_diff:+d})"
        )
    if pit_diff != 0:
        issues.append(
            f"Silver-to-Gold PIT mismatch: fact={fact_count}, pit_view={pit_view_count} "
            f"(diff={pit_diff:+d})"
        )
    if pit_duplicate_count > 0:
        issues.append(
            f"Gold PIT view contains {pit_duplicate_count} duplicate transaction_id row(s)"
        )

    passed = len(issues) == 0
    details = (
        f"Reconciled: staged={staged_count}, fact={fact_count}, "
        f"quarantined={quarantined_count}, gold_pit={pit_view_count} (0 duplicates)."
        if passed
        else "; ".join(issues)
    )
    return {
        "name": "Transaction Row-Count Reconciliation",
        "passed": passed,
        "details": details,
        "metrics": {
            "staged_count": staged_count,
            "fact_count": fact_count,
            "quarantined_count": quarantined_count,
            "pit_view_count": pit_view_count,
            "pit_duplicate_count": pit_duplicate_count,
            "unexplained_diff": unexplained_diff,
        },
    }


def run_all_tests():
    print("\n=======================================================")
    print("  Executing Data Quality & Integrity Test Suite")
    print("=======================================================")

    conn = get_connection()
    cursor = conn.cursor()

    tests = [
        test_single_active_scd2(cursor),
        test_temporal_window_validity(cursor),
        test_referential_integrity(cursor),
        test_fact_completeness(cursor),
        test_transaction_row_count_reconciliation(cursor),
    ]

    cursor.close()
    conn.close()

    all_passed = True
    print("\nTest Results Summary:")
    print("-" * 95)
    for t in tests:
        status = "[PASS]" if t["passed"] else "[FAIL]"
        if not t["passed"]:
            all_passed = False
        print(f"  {status} {t['name']:<42} | {t['details']}")
    print("-" * 95)

    if all_passed:
        print(f"\n  [SUCCESS] All {len(tests)} data quality tests passed with 100% score!\n")
    else:
        print("\n  [WARNING] Some data quality tests failed. Investigate above logs.\n")
    return all_passed


if __name__ == "__main__":
    run_all_tests()
