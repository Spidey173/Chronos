"""
Chronos - Silver Layer Transformation & Set-Based SCD Type 2 Engine
Processes staged raw data into cleansed Silver dimension & fact tables.
Loads customer, address catalog, and SCD Type 2 SQL directly from
sql/02_scd2_merge.sql as the single source of truth.
PostgreSQL 16 Compatible.
"""

import math
import os
import re
import sys
from datetime import datetime, timezone

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from src.db import get_connection

SCD2_SQL_PATH = os.path.join(BASE_DIR, "sql", "02_scd2_merge.sql")

_ISO_TIMESTAMP_PATTERN = re.compile(
    r"^\d{4}-\d{2}-\d{2}(?:[ T]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})?)?$"
)


GEO_CANONICAL_MAP = {
    "new delhi": "Delhi",
    "bengaluru": "Bangalore",
    "mysore": "Mysuru",
    "maharastra": "Maharashtra",
    "telengana": "Telangana",
    "tamilnadu": "Tamil Nadu",
}


def normalize_geo_field(value: str | None) -> str:
    """
    Standardizes a city or state string using the same rules applied in SQL:
    1. Strip leading/trailing whitespace.
    2. Map NULL or blank values to 'UNKNOWN'.
    3. Canonicalize known city/state aliases and typos (New Delhi -> Delhi,
       Bengaluru -> Bangalore, Mysore -> Mysuru, Maharastra -> Maharashtra,
       Telengana -> Telangana, Tamilnadu -> Tamil Nadu).
    4. Title-case all other values (matching PostgreSQL INITCAP).
    """
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return "UNKNOWN"
    cleaned = str(value).strip()
    if not cleaned:
        return "UNKNOWN"
    lower = cleaned.lower()
    if lower in GEO_CANONICAL_MAP:
        return GEO_CANONICAL_MAP[lower]
    return cleaned.title()


def validate_transaction_timestamp(raw_ts: str | None) -> tuple[bool, str | None, str | None]:
    """
    Performs strict format and calendar-aware timestamp validation.

    Accepted formats:
      - YYYY-MM-DD
      - YYYY-MM-DD HH:MM:SS[.ffffff][Z|±HH:MM]
      - YYYY-MM-DDTHH:MM:SS[.ffffff][Z|±HH:MM]

    Rejects impossible calendar dates (e.g., 2025-02-30, 2025-02-29, month 13, day 32)
    before casting to PostgreSQL TIMESTAMP. Timezone-aware timestamps are normalized
    to naive UTC strings for consistent storage in fact_transactions.txn_timestamp.

    Returns:
        tuple[bool, str | None, str | None]: (is_valid, rejection_reason, normalized_ts_str)
    """
    if raw_ts is None or not str(raw_ts).strip():
        return False, "NULL_TXN_TIMESTAMP", None

    cleaned = str(raw_ts).strip()
    if not _ISO_TIMESTAMP_PATTERN.match(cleaned):
        return False, "INVALID_TXN_TIMESTAMP_FORMAT", None

    # Normalize trailing 'Z' to '+00:00' for consistent ISO parsing across Python 3.10+
    iso_candidate = f"{cleaned[:-1]}+00:00" if cleaned.endswith("Z") else cleaned

    try:
        parsed = datetime.fromisoformat(iso_candidate)
    except ValueError:
        return False, "INVALID_CALENDAR_DATE", None

    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)

    fmt = "%Y-%m-%d %H:%M:%S.%f" if parsed.microsecond else "%Y-%m-%d %H:%M:%S"
    return True, None, parsed.strftime(fmt)


def load_scd2_sql_sections(sql_path: str = SCD2_SQL_PATH) -> dict[str, list[str]]:
    """
    Parses sql/02_scd2_merge.sql into named sections delimited by `-- @section: <name>`
    and splits each section into individual executable SQL statements.
    """
    if not os.path.isfile(sql_path):
        raise FileNotFoundError(f"SCD2 SQL source file not found: {sql_path}")

    with open(sql_path, "r", encoding="utf-8") as f:
        raw_sql = f.read()

    sections: dict[str, list[str]] = {}
    current_section: str | None = None
    buffer: list[str] = []

    def _flush_section(name: str | None, lines: list[str]) -> None:
        if not name:
            return
        block = "\n".join(lines)
        non_comment_lines = [
            line for line in block.splitlines() if not line.lstrip().startswith("--")
        ]
        cleaned_block = "\n".join(non_comment_lines)
        statements = [stmt.strip() for stmt in cleaned_block.split(";") if stmt.strip()]
        sections[name] = statements

    section_pattern = re.compile(r"^\s*--\s*@section:\s*(\w+)\s*$")
    for line in raw_sql.splitlines():
        match = section_pattern.match(line)
        if match:
            _flush_section(current_section, buffer)
            current_section = match.group(1)
            buffer = []
        else:
            buffer.append(line)

    _flush_section(current_section, buffer)
    return sections


def _execute_sql_section(
    cursor, section_name: str, params: dict, sql_path: str = SCD2_SQL_PATH
) -> None:
    """Loads and executes all statements in a named section from sql/02_scd2_merge.sql."""
    sections = load_scd2_sql_sections(sql_path)
    if section_name not in sections:
        raise KeyError(f"SQL section '{section_name}' not found in {sql_path}")

    for stmt in sections[section_name]:
        if "%(batch_name)s" in stmt:
            cursor.execute(stmt, params)
        else:
            cursor.execute(stmt)


def process_customers(cursor, batch_name: str) -> None:
    """Processes customer records using SCD Type 1 (deterministic deduplication + upsert)."""
    _execute_sql_section(cursor, "customers", {"batch_name": batch_name})
    print("  [*] dim_customers: Processed customer records via set-based upsert.")


def process_addresses_master(cursor, batch_name: str) -> None:
    """Inserts unique physical addresses into dim_addresses with standardized city/state."""
    _execute_sql_section(cursor, "addresses_master", {"batch_name": batch_name})
    print("  [*] dim_addresses: Updated master address catalog (with geo standardization).")


def process_scd2_addresses(cursor, batch_name: str) -> int:
    """
    Executes high-performance set-based SCD Type 2 logic for dim_customer_addresses
    directly from sql/02_scd2_merge.sql.
    """
    _execute_sql_section(cursor, "scd2_addresses", {"batch_name": batch_name})

    cursor.execute("SELECT COUNT(*) FROM tmp_filtered_addresses;")
    inserted_count = cursor.fetchone()[0]
    cursor.execute("DROP TABLE IF EXISTS tmp_filtered_addresses;")
    cursor.execute("DROP TABLE IF EXISTS tmp_incoming_addresses;")
    print(
        f"  [*] dim_customer_addresses (Set-Based SCD2): Processed {inserted_count} address transitions."
    )
    return inserted_count


def process_accounts(cursor, batch_name: str) -> None:
    """
    Processes bank accounts using SCD Type 1 upsert with deterministic deduplication.
    If a single batch contains multiple rows for the same account_id, retains the latest
    record ordered by opened_date DESC, _ingested_at DESC, ctid DESC.
    """
    sql = """
    INSERT INTO dim_accounts (
        account_id, customer_id, account_type, account_status, opened_date, branch_code
    )
    SELECT DISTINCT ON (account_id)
        account_id, customer_id, account_type, account_status, CAST(opened_date AS DATE), branch_code
    FROM stg_raw_accounts
    WHERE _source_batch = %s
    ORDER BY
        account_id,
        CAST(NULLIF(TRIM(opened_date), '') AS DATE) DESC NULLS LAST,
        _ingested_at DESC,
        ctid DESC
    ON CONFLICT(account_id) DO UPDATE SET
        account_status = EXCLUDED.account_status;
    """
    cursor.execute(sql, (batch_name,))
    print("  [*] dim_accounts: Processed accounts (with deterministic deduplication).")


def process_transactions(cursor, batch_name: str) -> tuple[int, int]:
    """
    Validates staged transactions for a batch:
    - Performs calendar-aware timestamp validation (rejecting impossible dates like 2025-02-30)
      before casting to PostgreSQL TIMESTAMP so invalid rows never crash the batch.
    - Quarantines invalid or duplicate records into fact_transactions_quarantine
      with an explicit rejection_reason and full audit metadata.
    - Inserts valid records into fact_transactions with standardized merchant_city.

    Returns:
        tuple[int, int]: (valid_inserted_count, quarantined_count)
    """
    # 1. Calendar-aware timestamp validation across distinct staged timestamps in this batch
    cursor.execute(
        """
        SELECT DISTINCT txn_timestamp
        FROM stg_raw_transactions
        WHERE _source_batch = %s;
        """,
        (batch_name,),
    )
    distinct_ts = [row[0] for row in cursor.fetchall()]

    cursor.execute("DROP TABLE IF EXISTS tmp_ts_validation;")
    cursor.execute(
        """
        CREATE TEMP TABLE tmp_ts_validation (
            raw_ts        VARCHAR(64),
            is_valid      BOOLEAN NOT NULL,
            ts_error      TEXT,
            normalized_ts VARCHAR(64)
        ) ON COMMIT DROP;
        """
    )

    if distinct_ts:
        ts_rows = []
        for raw_val in distinct_ts:
            is_valid, err_reason, norm_ts = validate_transaction_timestamp(raw_val)
            ts_rows.append((raw_val, is_valid, err_reason, norm_ts))
        cursor.executemany(
            """
            INSERT INTO tmp_ts_validation (raw_ts, is_valid, ts_error, normalized_ts)
            VALUES (%s, %s, %s, %s);
            """,
            ts_rows,
        )

    cursor.execute("DROP TABLE IF EXISTS tmp_evaluated_transactions;")
    cursor.execute(
        """
        CREATE TEMP TABLE tmp_evaluated_transactions ON COMMIT DROP AS
        WITH ranked AS (
            SELECT
                s.transaction_id,
                s.account_id,
                s.customer_id,
                s.txn_type,
                s.amount,
                s.currency,
                s.merchant_city,
                s.channel,
                s.txn_timestamp,
                s._source_batch,
                tsv.is_valid AS ts_is_valid,
                tsv.ts_error,
                tsv.normalized_ts,
                ROW_NUMBER() OVER (
                    PARTITION BY NULLIF(TRIM(s.transaction_id), '')
                    ORDER BY s._ingested_at ASC, s.ctid ASC
                ) AS txn_rn
            FROM stg_raw_transactions s
            LEFT JOIN tmp_ts_validation tsv
                ON s.txn_timestamp IS NOT DISTINCT FROM tsv.raw_ts
            WHERE s._source_batch = %s
        )
        SELECT
            r.*,
            CASE
                WHEN NULLIF(TRIM(r.transaction_id), '') IS NULL
                    THEN 'MISSING_TRANSACTION_ID'
                WHEN r.ts_is_valid IS DISTINCT FROM TRUE
                    THEN COALESCE(r.ts_error, 'NULL_TXN_TIMESTAMP')
                WHEN NULLIF(TRIM(r.amount), '') IS NULL
                    THEN 'NULL_AMOUNT'
                WHEN NOT (TRIM(r.amount) ~ '^-?\\d+(\\.\\d+)?$')
                    THEN 'NON_NUMERIC_AMOUNT'
                WHEN CAST(TRIM(r.amount) AS DECIMAL(14, 2)) <= 0
                    THEN 'NON_POSITIVE_AMOUNT'
                WHEN NULLIF(TRIM(r.account_id), '') IS NULL
                     OR NULLIF(TRIM(r.customer_id), '') IS NULL
                    THEN 'MISSING_ACCOUNT_OR_CUSTOMER_ID'
                WHEN NULLIF(TRIM(r.txn_type), '') IS NULL
                     OR NULLIF(TRIM(r.channel), '') IS NULL
                    THEN 'MISSING_TXN_TYPE_OR_CHANNEL'
                WHEN NOT EXISTS (
                    SELECT 1 FROM dim_customers c WHERE c.customer_id = TRIM(r.customer_id)
                )
                    THEN 'ORPHAN_CUSTOMER_ID'
                WHEN NOT EXISTS (
                    SELECT 1 FROM dim_accounts a WHERE a.account_id = TRIM(r.account_id)
                )
                    THEN 'ORPHAN_ACCOUNT_ID'
                WHEN r.txn_rn > 1 OR EXISTS (
                    SELECT 1 FROM fact_transactions ft WHERE ft.transaction_id = TRIM(r.transaction_id)
                )
                    THEN 'DUPLICATE_TRANSACTION_ID'
                ELSE NULL
            END AS rejection_reason
        FROM ranked r;
        """,
        (batch_name,),
    )

    # 2. Quarantine invalid / duplicate transactions
    cursor.execute(
        """
        INSERT INTO fact_transactions_quarantine (
            transaction_id,
            account_id,
            customer_id,
            txn_type,
            raw_amount,
            currency,
            merchant_city,
            channel,
            raw_txn_timestamp,
            rejection_reason,
            _source_batch
        )
        SELECT
            transaction_id,
            account_id,
            customer_id,
            txn_type,
            amount,
            currency,
            merchant_city,
            channel,
            txn_timestamp,
            rejection_reason,
            _source_batch
        FROM tmp_evaluated_transactions
        WHERE rejection_reason IS NOT NULL;
        """
    )
    quarantined_count = cursor.rowcount

    # 3. Insert valid transactions with standardized merchant_city and normalized timestamp
    cursor.execute(
        """
        INSERT INTO fact_transactions (
            transaction_id,
            account_id,
            customer_id,
            txn_type,
            amount,
            currency,
            merchant_city,
            channel,
            txn_timestamp
        )
        SELECT
            TRIM(transaction_id),
            TRIM(account_id),
            TRIM(customer_id),
            TRIM(txn_type),
            CAST(TRIM(amount) AS DECIMAL(14, 2)),
            COALESCE(NULLIF(TRIM(currency), ''), 'INR'),
            CASE
                WHEN NULLIF(TRIM(merchant_city), '') IS NULL THEN 'UNKNOWN'
                WHEN LOWER(TRIM(merchant_city)) = 'new delhi' THEN 'Delhi'
                WHEN LOWER(TRIM(merchant_city)) = 'bengaluru' THEN 'Bangalore'
                WHEN LOWER(TRIM(merchant_city)) = 'mysore' THEN 'Mysuru'
                ELSE INITCAP(TRIM(merchant_city))
            END AS merchant_city,
            TRIM(channel),
            CAST(normalized_ts AS TIMESTAMP)
        FROM tmp_evaluated_transactions
        WHERE rejection_reason IS NULL;
        """
    )
    valid_count = cursor.rowcount

    cursor.execute("DROP TABLE IF EXISTS tmp_evaluated_transactions;")
    cursor.execute("DROP TABLE IF EXISTS tmp_ts_validation;")
    print(
        f"  [*] fact_transactions: Inserted {valid_count} valid transactions; "
        f"quarantined {quarantined_count} invalid transactions."
    )
    return valid_count, quarantined_count


def run_pipeline(batch_name: str, cursor=None) -> int:
    print("\n=======================================================")
    print(f"  Executing Silver Transformation Engine: {batch_name}")
    print("=======================================================")

    own_conn = False
    conn = None
    if cursor is None:
        conn = get_connection()
        cursor = conn.cursor()
        own_conn = True

    process_customers(cursor, batch_name)
    process_addresses_master(cursor, batch_name)
    process_scd2_addresses(cursor, batch_name)
    process_accounts(cursor, batch_name)
    process_transactions(cursor, batch_name)

    # Count total records in staging for this batch
    cursor.execute(
        """
        SELECT
            (SELECT COUNT(*) FROM stg_raw_customers WHERE _source_batch = %s) +
            (SELECT COUNT(*) FROM stg_raw_addresses WHERE _source_batch = %s) +
            (SELECT COUNT(*) FROM stg_raw_accounts WHERE _source_batch = %s) +
            (SELECT COUNT(*) FROM stg_raw_transactions WHERE _source_batch = %s);
    """,
        (batch_name, batch_name, batch_name, batch_name),
    )
    total_transformed = cursor.fetchone()[0]

    if own_conn:
        conn.commit()
        cursor.close()
        conn.close()

    print(f"  [SUCCESS] Silver layer updated for {batch_name}.\n")
    return total_transformed


if __name__ == "__main__":
    batch = sys.argv[1] if len(sys.argv) > 1 else "batch_2024_01_01"
    run_pipeline(batch)
