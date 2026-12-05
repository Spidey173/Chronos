"""
Unit Tests for Retail Multi-Format Date/Time Parsing, Quarantine Routing,
Batch Assignment, Currency/Geo Cleaning, and Retail Gold Schema Privacy.
"""

import os
from datetime import date, datetime, time

from src.analytics.retail_warehouse_pipeline import build_retail_export_query
from src.ingestion.date_utils import (
    assign_quarter_batch,
    parse_retail_date,
    parse_retail_time,
    parse_retail_timestamp,
)
from src.ingestion.prepare_shop_sales_batches import (
    clean_city,
    clean_numeric,
    clean_return_flag,
    clean_state,
    process_retail_dataset,
)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def test_parse_retail_date_supported_formats():
    assert parse_retail_date("2025-09-05") == (True, None, date(2025, 9, 5))
    assert parse_retail_date("16/06/2025") == (True, None, date(2025, 6, 16))
    assert parse_retail_date("05-10-24") == (True, None, date(2024, 5, 10))
    assert parse_retail_date("10-30-24") == (True, None, date(2024, 10, 30))
    assert parse_retail_date("Oct 23, 2025") == (True, None, date(2025, 10, 23))
    assert parse_retail_date("2024-02-29") == (True, None, date(2024, 2, 29))


def test_parse_retail_date_strict_ambiguity_detection():
    # Both month and day <= 12 and unequal -> flagged when strict_ambiguity=True
    ok, err, parsed = parse_retail_date("05-10-24", strict_ambiguity=True)
    assert ok is False
    assert err == "AMBIGUOUS_DATE_FORMAT"
    assert parsed is None

    # Unambiguous MM-DD-YY (day=30 > 12) still parses even in strict mode
    assert parse_retail_date("10-30-24", strict_ambiguity=True) == (True, None, date(2024, 10, 30))


def test_parse_retail_date_rejects_impossible_and_missing():
    assert parse_retail_date("31/02/2025") == (False, "INVALID_CALENDAR_DATE", None)
    assert parse_retail_date("2025-13-40") == (False, "INVALID_CALENDAR_DATE", None)
    assert parse_retail_date("2025-02-29") == (False, "INVALID_CALENDAR_DATE", None)
    assert parse_retail_date("not_recorded") == (False, "NULL_OR_SENTINEL_DATE", None)
    assert parse_retail_date("") == (False, "NULL_OR_SENTINEL_DATE", None)
    assert parse_retail_date(None) == (False, "NULL_DATE", None)


def test_parse_retail_time_valid_informal_and_invalid():
    assert parse_retail_time("16:02:56") == (True, None, time(16, 2, 56))
    assert parse_retail_time("noon") == (True, None, time(12, 0, 0))
    assert parse_retail_time("8pm") == (True, None, time(20, 0, 0))
    assert parse_retail_time("9:5 AM") == (True, None, time(9, 5, 0))
    assert parse_retail_time("25:61:00") == (False, "INVALID_TIME_VALUE", None)
    assert parse_retail_time("") == (False, "NULL_TIME", None)


def test_assign_quarter_batch_never_pollutes_real_quarter():
    assert assign_quarter_batch(datetime(2025, 6, 16, 12, 0, 0)) == "batch_2025_q2"
    assert assign_quarter_batch(datetime(2024, 1, 15, 9, 5, 0)) == "batch_2024_q1"
    assert assign_quarter_batch(None) == "batch_unparsed_quarantine"


def test_parse_retail_timestamp_combines_and_normalizes():
    ok, err, iso, dt = parse_retail_timestamp("Oct 23, 2025", "8pm")
    assert ok is True
    assert err is None
    assert iso == "2025-10-23 20:00:00"
    assert dt == datetime(2025, 10, 23, 20, 0, 0)


def test_retail_cleaning_helpers():
    assert clean_city("BANGALORE") == "Bengaluru"
    assert clean_city("Mysore") == "Mysuru"
    assert clean_city(" chennai ") == "Chennai"
    assert clean_state("Maharastra") == "Maharashtra"
    assert clean_state("Telengana") == "Telangana"
    assert clean_state("Tamilnadu") == "Tamil Nadu"
    assert clean_state("", fallback_city="Bengaluru") == "Karnataka"
    assert clean_numeric("₹2,680.14") == 2680.14
    assert clean_numeric("unknown") is None
    assert clean_return_flag("TRUE") == "Yes"
    assert clean_return_flag("N") == "No"


def test_retail_gold_sql_omits_pii_and_export_uses_identifier():
    sql_path = os.path.join(BASE_DIR, "sql", "04_retail_warehouse.sql")
    with open(sql_path, "r", encoding="utf-8") as f:
        retail_sql = f.read()

    c360_sql = retail_sql.split("CREATE OR REPLACE VIEW view_retail_customer_360 AS")[1].split(
        "CREATE OR REPLACE VIEW view_retail_channel_payment_summary"
    )[0]
    assert "email" not in c360_sql.lower()
    assert "phone" not in c360_sql.lower()
    assert "customer_name" not in c360_sql.lower()

    q = build_retail_export_query("view_retail_customer_360")
    assert q.as_string() == 'SELECT * FROM "view_retail_customer_360";'


def test_process_retail_dataset_reconciles_full_csv(tmp_path):
    """End-to-end deterministic reconciliation check on the real raw CSV."""
    res = process_retail_dataset(output_dir=str(tmp_path / "shop_sales"))
    assert res["total_raw"] == 12_150
    assert res["valid_total"] + res["quarantined_total"] == 12_150
    assert res["valid_total"] == 11_772
    assert res["quarantined_total"] == 378
    assert "batch_unparsed_quarantine" not in res["batches"]
    assert os.path.isfile(
        tmp_path / "shop_sales" / "batch_unparsed_quarantine" / "retail_orders_quarantine.csv"
    )
