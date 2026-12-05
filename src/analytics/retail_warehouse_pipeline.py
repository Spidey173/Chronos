"""
Chronos Retail - PostgreSQL 16 Loader & Privacy-Conscious Gold Mart Exporter.
Loads cleaned retail quarterly batches and quarantine audit records into PostgreSQL
(sql/04_retail_warehouse.sql) and exports recruiter-safe Gold CSVs to data/gold/
using psycopg.sql.Identifier.
"""

import csv
import os
import sys

from psycopg import sql

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from src.db import get_connection
from src.ingestion.prepare_shop_sales_batches import DEFAULT_OUT_DIR

GOLD_DIR = os.path.join(BASE_DIR, "data", "gold")
RETAIL_SQL_PATH = os.path.join(BASE_DIR, "sql", "04_retail_warehouse.sql")


def build_retail_export_query(view_name: str) -> sql.Composed:
    """Safely composes a SELECT query using psycopg.sql.Identifier."""
    if not view_name or not isinstance(view_name, str):
        raise ValueError("view_name must be a non-empty string")
    return sql.SQL("SELECT * FROM {};").format(sql.Identifier(view_name))


def _load_csv_into_table(
    cursor, csv_path: str, table_name: str, batch_col: str | None = None
) -> int:
    if not os.path.isfile(csv_path):
        return 0
    with open(csv_path, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
    if not rows:
        return 0

    if batch_col and batch_col in rows[0]:
        batch_values = sorted({r[batch_col] for r in rows if r.get(batch_col)})
        if batch_values:
            delete_query = sql.SQL("DELETE FROM {tbl} WHERE {col} = ANY(%s)").format(
                tbl=sql.Identifier(table_name),
                col=sql.Identifier(batch_col),
            )
            cursor.execute(delete_query, (batch_values,))

    cols = list(rows[0].keys())
    query = sql.SQL("INSERT INTO {tbl} ({cols}) VALUES ({vals})").format(
        tbl=sql.Identifier(table_name),
        cols=sql.SQL(", ").join(sql.Identifier(c) for c in cols),
        vals=sql.SQL(", ").join(sql.Placeholder() for _ in cols),
    )
    data = [[(None if r[c] == "" else r[c]) for c in cols] for r in rows]
    cursor.executemany(query, data)
    return len(rows)


def run_retail_warehouse_load_and_export(
    bronze_dir: str = DEFAULT_OUT_DIR,
    *,
    clean_start: bool = False,
) -> dict:
    """
    Initializes sql/04_retail_warehouse.sql, loads all cleaned quarterly batches and
    quarantine records into PostgreSQL 16, and exports privacy-conscious Gold CSVs.
    """
    with open(RETAIL_SQL_PATH, "r", encoding="utf-8") as f:
        retail_sql = f.read()

    loaded_valid = 0
    loaded_quarantined = 0

    with get_connection() as conn, conn.cursor() as cur:
        if clean_start:
            cur.execute("""
                DROP VIEW IF EXISTS view_retail_operational_anomalies CASCADE;
                DROP VIEW IF EXISTS view_retail_channel_payment_summary CASCADE;
                DROP VIEW IF EXISTS view_retail_customer_360 CASCADE;
                DROP TABLE IF EXISTS fact_retail_quarantine CASCADE;
                DROP TABLE IF EXISTS fact_retail_orders CASCADE;
            """)
        cur.execute(retail_sql)

        batch_dirs = sorted(
            d
            for d in os.listdir(bronze_dir)
            if os.path.isdir(os.path.join(bronze_dir, d)) and d.startswith("batch_")
        )
        for b_name in batch_dirs:
            clean_csv = os.path.join(bronze_dir, b_name, "retail_orders_clean.csv")
            quar_csv = os.path.join(bronze_dir, b_name, "retail_orders_quarantine.csv")
            loaded_valid += _load_csv_into_table(
                cur, clean_csv, "fact_retail_orders", batch_col="source_batch"
            )
            loaded_quarantined += _load_csv_into_table(
                cur, quar_csv, "fact_retail_quarantine", batch_col="assigned_batch"
            )

        conn.commit()

        # Export privacy-conscious retail Gold views
        os.makedirs(GOLD_DIR, exist_ok=True)
        exports = [
            ("view_retail_customer_360", "retail_customer_360.csv"),
            ("view_retail_channel_payment_summary", "retail_channel_payment_summary.csv"),
            ("view_retail_operational_anomalies", "retail_operational_anomalies.csv"),
        ]
        exported_counts = {}
        for view_name, filename in exports:
            cur.execute(build_retail_export_query(view_name))
            rows = cur.fetchall()
            col_names = [desc[0] for desc in cur.description]
            out_path = os.path.join(GOLD_DIR, filename)
            with open(out_path, mode="w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(col_names)
                writer.writerows(rows)
            exported_counts[filename] = len(rows)
            print(f"  [+] Exported {view_name} -> data/gold/{filename} ({len(rows):,} rows)")

    return {
        "loaded_valid": loaded_valid,
        "loaded_quarantined": loaded_quarantined,
        "exported_counts": exported_counts,
    }
