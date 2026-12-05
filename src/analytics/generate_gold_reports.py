"""
Chronos - Gold Layer Report Exporter
Queries the Gold analytical views and exports CSV business marts into data/gold/.
Uses psycopg.sql.Identifier for safe dynamic SQL identifier composition.
PostgreSQL 16 Compatible.
"""

import csv
import os
import sys

from psycopg import sql

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from src.db import get_connection

GOLD_DIR = os.path.join(BASE_DIR, "data", "gold")


def build_export_query(view_name: str) -> sql.Composed:
    """Safely composes a SELECT query for a dynamic view name using psycopg.sql.Identifier."""
    if not view_name or not isinstance(view_name, str):
        raise ValueError("view_name must be a non-empty string")
    return sql.SQL("SELECT * FROM {};").format(sql.Identifier(view_name))


def export_view_to_csv(cursor, view_name, output_filename):
    os.makedirs(GOLD_DIR, exist_ok=True)
    out_path = os.path.join(GOLD_DIR, output_filename)

    query = build_export_query(view_name)
    cursor.execute(query)
    rows = cursor.fetchall()
    column_names = [desc[0] for desc in cursor.description]

    with open(out_path, mode="w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(column_names)
        writer.writerows(rows)

    print(f"  [+] Exported {view_name} -> data/gold/{output_filename} ({len(rows)} records)")


def run_gold_exports():
    print("\n=======================================================")
    print("  Generating Gold Layer Business Marts & Audit Reports")
    print("=======================================================")

    conn = get_connection()
    cursor = conn.cursor()

    export_view_to_csv(cursor, "view_point_in_time_transactions", "point_in_time_audit_report.csv")
    export_view_to_csv(cursor, "view_fraud_geo_mismatch_alerts", "fraud_geo_mismatch_alerts.csv")
    export_view_to_csv(cursor, "view_customer_360_mart", "customer_360_executive_mart.csv")

    cursor.close()
    conn.close()
    print("  [SUCCESS] All Gold analytical marts generated successfully.\n")


if __name__ == "__main__":
    run_gold_exports()
