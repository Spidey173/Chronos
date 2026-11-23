"""
Automated Data Quality & Warehouse Integrity Test Suite.
Verifies critical invariant rules across PostgreSQL 16 Silver and Gold layers.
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
