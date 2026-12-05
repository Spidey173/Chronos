"""
Chronos - Atomic & Idempotent Pipeline Orchestrator.
Manages transactional batch execution, cryptographic checksum verification,
and stateful audit logging in the batch_log table.
"""

import hashlib
import os
import sys

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from src.db import get_connection
from src.ingestion.ingest_bronze import ingest_batch
from src.transforms.scd2_engine import run_pipeline

BRONZE_DIR = os.path.join(BASE_DIR, "data", "bronze")


def compute_batch_checksum(batch_name: str, bronze_dir: str | None = None) -> str:
    """Computes a deterministic SHA-256 checksum across all files in a batch folder."""
    base_dir = bronze_dir or BRONZE_DIR
    batch_path = os.path.join(base_dir, batch_name)
    if not os.path.isdir(batch_path):
        raise FileNotFoundError(f"Batch directory not found: {batch_path}")

    hasher = hashlib.sha256()
    files = sorted(os.listdir(batch_path))
    for fname in files:
        if fname.endswith(".csv"):
            fpath = os.path.join(batch_path, fname)
            hasher.update(fname.encode("utf-8"))
            with open(fpath, "rb") as f:
                while chunk := f.read(65536):
                    hasher.update(chunk)
    return hasher.hexdigest()


def process_batch_transactional(batch_name: str, bronze_dir: str | None = None) -> dict:
    """
    Executes ingestion and transformation for a single batch wrapped in an atomic transaction.
    Guarantees idempotency: re-running an already-successful batch with the same checksum is a no-op.
    """
    checksum = compute_batch_checksum(batch_name, bronze_dir=bronze_dir)

    # 1. Check idempotency state
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT status, checksum, records_staged, records_transformed FROM batch_log WHERE batch_id = %s;",
            (batch_name,),
        )
        row = cur.fetchone()
        if row and row[0] == "SUCCESS" and row[1] == checksum:
            print(
                f"  [IDEMPOTENT SKIP] Batch '{batch_name}' was already processed successfully "
                f"(checksum: {checksum[:8]}...). Skipping execution."
            )
            return {
                "batch_name": batch_name,
                "status": "SKIPPED",
                "checksum": checksum,
                "records_staged": row[2],
                "records_transformed": row[3],
            }

    # 2. Execute batch inside an atomic transaction with rollback on failure
    print("\n=======================================================")
    print(f"  Executing Atomic Batch Transaction: {batch_name}")
    print(f"  Batch Checksum: {checksum}")
    print("=======================================================")

    conn = get_connection()
    try:
        with conn.transaction(), conn.cursor() as cur:
            # Register batch in progress
            cur.execute(
                """
                    INSERT INTO batch_log (batch_id, checksum, status, loaded_at)
                    VALUES (%s, %s, 'IN_PROGRESS', CURRENT_TIMESTAMP)
                    ON CONFLICT (batch_id) DO UPDATE SET
                        checksum = EXCLUDED.checksum,
                        status = 'IN_PROGRESS',
                        error_message = NULL,
                        completed_at = NULL;
                    """,
                (batch_name, checksum),
            )

            # Ingest Bronze staging
            records_staged = ingest_batch(batch_name, cursor=cur, bronze_dir=bronze_dir)

            # Run Silver transforms & SCD2
            records_transformed = run_pipeline(batch_name, cursor=cur)

            # Finalize batch log
            cur.execute(
                """
                    UPDATE batch_log
                    SET status = 'SUCCESS',
                        records_staged = %s,
                        records_transformed = %s,
                        completed_at = CURRENT_TIMESTAMP
                    WHERE batch_id = %s;
                    """,
                (records_staged, records_transformed, batch_name),
            )

        conn.close()
        print(
            f"  [TRANSACTION COMMITTED] Batch '{batch_name}' committed successfully "
            f"({records_staged} staged, {records_transformed} transformed).\n"
        )
        return {
            "batch_name": batch_name,
            "status": "SUCCESS",
            "checksum": checksum,
            "records_staged": records_staged,
            "records_transformed": records_transformed,
        }

    except Exception as e:
        conn.close()
        # Log failure status in a separate transaction
        try:
            with get_connection() as fail_conn, fail_conn.cursor() as fail_cur:
                fail_cur.execute(
                    """
                    INSERT INTO batch_log (batch_id, checksum, status, error_message, completed_at)
                    VALUES (%s, %s, 'FAILED', %s, CURRENT_TIMESTAMP)
                    ON CONFLICT (batch_id) DO UPDATE SET
                        status = 'FAILED',
                        error_message = EXCLUDED.error_message,
                        completed_at = CURRENT_TIMESTAMP;
                    """,
                    (batch_name, checksum, str(e)),
                )
                fail_conn.commit()
        except Exception as log_err:  # noqa: BLE001
            print(f"  [ERROR] Failed to update batch_log on failure: {log_err}")

        print(f"  [TRANSACTION ROLLED BACK] Batch '{batch_name}' failed: {e}\n")
        raise
