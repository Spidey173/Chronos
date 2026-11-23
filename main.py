"""
Chronos - End-to-End Pipeline Master Orchestrator
Executes the full data lifecycle from Bronze ingestion to Gold analytical marts.
PostgreSQL 16 Compatible.

Usage:
    python3 main.py
"""

import argparse
import os

from src.db import get_connection
from src.pipeline import process_batch_transactional

BASE_DIR = os.path.dirname(os.path.abspath(__file__))


def print_header(title):
    print("\n" + "=" * 70)
    print(f"  {title.upper()}")
    print("=" * 70)


def step_0_init_database(clean_start=False):
    print_header("Step 0: Initializing Silver Warehouse DDL")
    conn = get_connection()
    cursor = conn.cursor()

    if clean_start:
        # Clean start drops views and tables to start fresh
        cursor.execute("""
        DROP VIEW IF EXISTS view_customer_360_mart CASCADE;
        DROP VIEW IF EXISTS view_fraud_geo_mismatch_alerts CASCADE;
        DROP VIEW IF EXISTS view_point_in_time_transactions CASCADE;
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
        conn.commit()
        print("  [+] Clean start requested: reset warehouse schema.")

    ddl_path = os.path.join(BASE_DIR, "sql", "01_ddl_schema.sql")
    with open(ddl_path, "r", encoding="utf-8") as f:
        ddl_sql = f.read()

    cursor.execute(ddl_sql)
    conn.commit()
    cursor.close()
    conn.close()
    print("  [+] Warehouse schema and batch_log audit table initialized.")


def step_1_generate_mock_data():
    print_header("Step 1: Generating Mock Core Banking Feeds")
    from src.generator.generate_mock_data import generate_batch_1, generate_batch_2

    generate_batch_1()
    generate_batch_2()


def step_2_ingest_and_transform_batch(batch_name):
    print_header(f"Processing Batch: {batch_name}")
    return process_batch_transactional(batch_name)


def step_3_apply_gold_views():
    print_header("Step 3: Creating Gold Layer Analytical Views")
    gold_views_path = os.path.join(BASE_DIR, "sql", "03_gold_queries.sql")
    with open(gold_views_path, "r", encoding="utf-8") as f:
        gold_sql = f.read()

    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute(gold_sql)
    conn.commit()
    cursor.close()
    conn.close()
    print("  [+] Gold views registered in data warehouse.")


def step_4_export_gold_reports():
    print_header("Step 4: Exporting Business Marts & Audit Reports")
    from src.analytics.generate_gold_reports import run_gold_exports

    run_gold_exports()


def step_5_run_quality_checks():
    print_header("Step 5: Executing Automated Data Quality Tests")
    from src.quality.data_quality_tests import run_all_tests

    return run_all_tests()


def main():
    parser = argparse.ArgumentParser(description="Chronos Data Pipeline Orchestrator")
    parser.add_argument(
        "--reset", action="store_true", help="Drop and recreate database schema before running"
    )
    args = parser.parse_args()

    print("\n" + "#" * 70)
    print("   CHRONOS - END-TO-END DATA PIPELINE EXECUTION")
    print("#" * 70)

    # 1. Initialize DDL (safe, non-destructive by default)
    step_0_init_database(clean_start=args.reset)

    # 2. Generate simulated banking feeds
    step_1_generate_mock_data()

    # 3. Process Batch 1 (2024-01-01 Baseline) - Idempotent
    step_2_ingest_and_transform_batch("batch_2024_01_01")

    # 4. Process Batch 2 (2026-05-11 Relocation & State Change) - Idempotent
    step_2_ingest_and_transform_batch("batch_2026_05_11")

    # 5. Build Gold Layer Views
    step_3_apply_gold_views()

    # 6. Export Reports
    step_4_export_gold_reports()

    # 7. Run Data Quality Suite
    tests_passed = step_5_run_quality_checks()

    print("\n" + "#" * 70)
    if tests_passed:
        print("   PIPELINE RUN COMPLETED SUCCESSFULLY: ALL STAGES & TESTS PASSED!")
    else:
        print("   PIPELINE FINISHED WITH QUALITY WARNINGS!")
    print("#" * 70 + "\n")
    return 0 if tests_passed else 1


if __name__ == "__main__":
    main()
