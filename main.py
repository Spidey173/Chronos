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


def step_2_ingest_and_transform_batch(batch_name, bronze_dir=None):
    print_header(f"Processing Batch: {batch_name}")
    return process_batch_transactional(batch_name, bronze_dir=bronze_dir)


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
    parser.add_argument(
        "--source-csv",
        type=str,
        default=os.path.join(BASE_DIR, "data", "raw", "shop_sales_dirty_dataset.csv"),
        help="Path to raw dirty CSV file to ingest into Bronze batches (default: data/raw/shop_sales_dirty_dataset.csv)",
    )
    parser.add_argument(
        "--demo",
        action="store_true",
        help="Run the legacy 2-batch demo fixture instead of the primary CSV dataset",
    )
    parser.add_argument(
        "--synthetic",
        action="store_true",
        help="Run pipeline on a generated synthetic workload instead of the primary CSV dataset",
    )
    parser.add_argument(
        "--customers", type=int, default=5_000, help="Synthetic customer count (with --synthetic)"
    )
    parser.add_argument(
        "--transactions",
        type=int,
        default=50_000,
        help="Synthetic transaction count (with --synthetic)",
    )
    parser.add_argument(
        "--batches", type=int, default=5, help="Synthetic batch count (with --synthetic)"
    )
    parser.add_argument(
        "--seed", type=int, default=42, help="Random seed for synthetic workload generation"
    )
    args = parser.parse_args()

    print("\n" + "#" * 70)
    print("   CHRONOS - END-TO-END DATA PIPELINE EXECUTION")
    print("#" * 70)

    if args.demo:
        step_0_init_database(clean_start=args.reset)
        step_1_generate_mock_data()
        step_2_ingest_and_transform_batch("batch_2024_01_01")
        step_2_ingest_and_transform_batch("batch_2026_05_11")
        step_3_apply_gold_views()
        step_4_export_gold_reports()
        tests_passed = step_5_run_quality_checks()
    elif args.synthetic:
        from src.generator.generate_mock_data import generate_synthetic_workload

        step_0_init_database(clean_start=args.reset)
        synthetic_dir = os.path.join(BASE_DIR, "data", "bronze", "synthetic")
        generate_synthetic_workload(
            num_customers=args.customers,
            num_transactions=args.transactions,
            num_batches=args.batches,
            output_dir=synthetic_dir,
            seed=args.seed,
        )
        batch_dirs = sorted(
            d
            for d in os.listdir(synthetic_dir)
            if os.path.isdir(os.path.join(synthetic_dir, d)) and d.startswith("batch_")
        )
        for batch_name in batch_dirs:
            step_2_ingest_and_transform_batch(batch_name, bronze_dir=synthetic_dir)
        step_3_apply_gold_views()
        step_4_export_gold_reports()
        tests_passed = step_5_run_quality_checks()
    else:
        from src.analytics.retail_warehouse_pipeline import run_retail_warehouse_load_and_export
        from src.ingestion.prepare_shop_sales_batches import (
            DEFAULT_OUT_DIR,
            process_retail_dataset,
        )

        print_header("Step 1: Cleaning, Validating & Batching Retail Source CSV")
        metrics = process_retail_dataset(source_csv=args.source_csv, output_dir=DEFAULT_OUT_DIR)

        print_header("Step 2: Loading Retail Warehouse & Exporting Privacy-Conscious Gold Marts")
        wh_res = run_retail_warehouse_load_and_export(
            bronze_dir=DEFAULT_OUT_DIR, clean_start=args.reset
        )
        tests_passed = (
            wh_res["loaded_valid"] == metrics["valid_total"]
            and wh_res["loaded_quarantined"] == metrics["quarantined_total"]
        )

    print("\n" + "#" * 70)
    if tests_passed:
        print("   PIPELINE RUN COMPLETED SUCCESSFULLY: ALL STAGES & TESTS PASSED!")
    else:
        print("   PIPELINE FINISHED WITH QUALITY WARNINGS!")
    print("#" * 70 + "\n")
    return 0 if tests_passed else 1


if __name__ == "__main__":
    main()
