"""
Unit Tests for Set-Based SCD Type 2 Engine Edge Cases.
Validates:
1. New customers (initial version creation)
2. Address changes (retirement of prior version, insertion of active version)
3. Unchanged rows (idempotency, no duplicate versions)
4. Multiple transitions in the same batch (chronological chaining via window functions)
5. Late-arriving / out-of-order records (bounded historical interval insertion)
6. Database constraints (partial unique index on is_current, temporal check constraint)
"""

import psycopg
import pytest

from src.transforms.scd2_engine import process_scd2_addresses


def test_scd2_new_customer(db_cursor):
    """Edge Case 1: Brand new customer registering their first address."""
    batch_name = "test_batch_new_cust"

    # Seed customer and master address
    db_cursor.execute("""
        INSERT INTO dim_customers (customer_id, first_name, last_name, email, phone, date_of_birth)
        VALUES ('C_UNIT_1', 'Test', 'User', 'unit1@bank.in', '+91-9999999991', '1990-01-01');

        INSERT INTO dim_addresses (address_id, address_line_1, city, state, pincode)
        VALUES ('A_UNIT_1', '1 Main St', 'Bangalore', 'Karnataka', '560001');

        CREATE TABLE IF NOT EXISTS stg_raw_addresses (
            address_id VARCHAR(64), customer_id VARCHAR(64), address_type VARCHAR(64),
            address_line_1 VARCHAR(255), city VARCHAR(64), state VARCHAR(64), pincode VARCHAR(32),
            country VARCHAR(64), effective_date VARCHAR(32), _source_batch VARCHAR(64),
            _ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );

        INSERT INTO stg_raw_addresses (customer_id, address_id, address_type, effective_date, _source_batch)
        VALUES ('C_UNIT_1', 'A_UNIT_1', 'COMMUNICATION', '2024-01-01 00:00:00', 'test_batch_new_cust');
    """)

    process_scd2_addresses(db_cursor, batch_name)

    db_cursor.execute("""
        SELECT customer_id, address_id, address_type, valid_from, valid_to, is_current
        FROM dim_customer_addresses
        WHERE customer_id = 'C_UNIT_1';
    """)
    rows = db_cursor.fetchall()

    assert len(rows) == 1
    cust_id, addr_id, addr_type, v_from, v_to, is_curr = rows[0]
    assert cust_id == "C_UNIT_1"
    assert addr_id == "A_UNIT_1"
    assert addr_type == "COMMUNICATION"
    assert str(v_from) == "2024-01-01 00:00:00"
    assert v_to is None
    assert is_curr is True


def test_scd2_address_change(db_cursor):
    """Edge Case 2: Customer changes address in a subsequent batch."""
    batch_1 = "test_batch_change_1"
    batch_2 = "test_batch_change_2"

    db_cursor.execute("""
        INSERT INTO dim_customers (customer_id, first_name, last_name, email, phone, date_of_birth)
        VALUES ('C_UNIT_2', 'Test', 'User', 'unit2@bank.in', '+91-9999999992', '1990-01-01');

        INSERT INTO dim_addresses (address_id, address_line_1, city, state, pincode)
        VALUES ('A_UNIT_2A', '10 MG Rd', 'Udupi', 'Karnataka', '576101'),
               ('A_UNIT_2B', '20 Indiranagar', 'Bangalore', 'Karnataka', '560038');

        INSERT INTO stg_raw_addresses (customer_id, address_id, address_type, effective_date, _source_batch)
        VALUES ('C_UNIT_2', 'A_UNIT_2A', 'COMMUNICATION', '2024-01-01 00:00:00', 'test_batch_change_1');
    """)
    process_scd2_addresses(db_cursor, batch_1)

    # Process Batch 2 with relocation
    db_cursor.execute("""
        INSERT INTO stg_raw_addresses (customer_id, address_id, address_type, effective_date, _source_batch)
        VALUES ('C_UNIT_2', 'A_UNIT_2B', 'COMMUNICATION', '2026-05-11 00:00:00', 'test_batch_change_2');
    """)
    process_scd2_addresses(db_cursor, batch_2)

    db_cursor.execute("""
        SELECT address_id, valid_from, valid_to, is_current
        FROM dim_customer_addresses
        WHERE customer_id = 'C_UNIT_2'
        ORDER BY valid_from ASC;
    """)
    rows = db_cursor.fetchall()

    assert len(rows) == 2
    # Retired historical version
    assert rows[0][0] == "A_UNIT_2A"
    assert str(rows[0][1]) == "2024-01-01 00:00:00"
    assert str(rows[0][2]) == "2026-05-11 00:00:00"
    assert rows[0][3] is False

    # New active version
    assert rows[1][0] == "A_UNIT_2B"
    assert str(rows[1][1]) == "2026-05-11 00:00:00"
    assert rows[1][2] is None
    assert rows[1][3] is True


def test_scd2_unchanged_row(db_cursor):
    """Edge Case 3: Customer appears in new batch with identical address (no-op)."""
    batch_1 = "test_batch_noop_1"
    batch_2 = "test_batch_noop_2"

    db_cursor.execute("""
        INSERT INTO dim_customers (customer_id, first_name, last_name, email, phone, date_of_birth)
        VALUES ('C_UNIT_3', 'Test', 'User', 'unit3@bank.in', '+91-9999999993', '1990-01-01');

        INSERT INTO dim_addresses (address_id, address_line_1, city, state, pincode)
        VALUES ('A_UNIT_3', '50 Brigade Rd', 'Bangalore', 'Karnataka', '560025');

        INSERT INTO stg_raw_addresses (customer_id, address_id, address_type, effective_date, _source_batch)
        VALUES ('C_UNIT_3', 'A_UNIT_3', 'COMMUNICATION', '2024-01-01 00:00:00', 'test_batch_noop_1');
    """)
    process_scd2_addresses(db_cursor, batch_1)

    # Re-feed same address in batch 2
    db_cursor.execute("""
        INSERT INTO stg_raw_addresses (customer_id, address_id, address_type, effective_date, _source_batch)
        VALUES ('C_UNIT_3', 'A_UNIT_3', 'COMMUNICATION', '2026-05-11 00:00:00', 'test_batch_noop_2');
    """)
    process_scd2_addresses(db_cursor, batch_2)

    db_cursor.execute("""
        SELECT address_id, valid_from, valid_to, is_current
        FROM dim_customer_addresses
        WHERE customer_id = 'C_UNIT_3';
    """)
    rows = db_cursor.fetchall()

    # Zero duplicate versions created
    assert len(rows) == 1
    assert rows[0][0] == "A_UNIT_3"
    assert str(rows[0][1]) == "2024-01-01 00:00:00"
    assert rows[0][2] is None
    assert rows[0][3] is True


def test_scd2_multiple_changes_same_batch(db_cursor):
    """Edge Case 4: Multiple address updates for the same customer within the same batch."""
    batch_multi = "test_batch_multi_change"

    db_cursor.execute("""
        INSERT INTO dim_customers (customer_id, first_name, last_name, email, phone, date_of_birth)
        VALUES ('C_UNIT_4', 'Multi', 'Moves', 'multi@bank.in', '+91-9999999994', '1990-01-01');

        INSERT INTO dim_addresses (address_id, address_line_1, city, state, pincode)
        VALUES ('A_MULTI_1', '100 Beach Rd', 'Udupi', 'Karnataka', '576101'),
               ('A_MULTI_2', '200 Lake View', 'Bangalore', 'Karnataka', '560001'),
               ('A_MULTI_3', '300 Hill Crest', 'Mumbai', 'Maharashtra', '400001');

        -- Initial active state
        INSERT INTO dim_customer_addresses (customer_id, address_id, address_type, valid_from, valid_to, is_current)
        VALUES ('C_UNIT_4', 'A_MULTI_1', 'COMMUNICATION', '2024-01-01 00:00:00'::timestamp, NULL, TRUE);

        -- Same incoming batch contains two sequential relocations
        INSERT INTO stg_raw_addresses (customer_id, address_id, address_type, effective_date, _source_batch)
        VALUES 
            ('C_UNIT_4', 'A_MULTI_2', 'COMMUNICATION', '2025-06-01 00:00:00', 'test_batch_multi_change'),
            ('C_UNIT_4', 'A_MULTI_3', 'COMMUNICATION', '2026-01-01 00:00:00', 'test_batch_multi_change');
    """)

    process_scd2_addresses(db_cursor, batch_multi)

    db_cursor.execute("""
        SELECT address_id, valid_from, valid_to, is_current
        FROM dim_customer_addresses
        WHERE customer_id = 'C_UNIT_4'
        ORDER BY valid_from ASC;
    """)
    rows = db_cursor.fetchall()

    assert len(rows) == 3
    # Version 1 (Initial retired at first batch change)
    assert rows[0][0] == "A_MULTI_1"
    assert str(rows[0][1]) == "2024-01-01 00:00:00"
    assert str(rows[0][2]) == "2025-06-01 00:00:00"
    assert rows[0][3] is False

    # Version 2 (Intermediate within batch)
    assert rows[1][0] == "A_MULTI_2"
    assert str(rows[1][1]) == "2025-06-01 00:00:00"
    assert str(rows[1][2]) == "2026-01-01 00:00:00"
    assert rows[1][3] is False

    # Version 3 (Final active state)
    assert rows[2][0] == "A_MULTI_3"
    assert str(rows[2][1]) == "2026-01-01 00:00:00"
    assert rows[2][2] is None
    assert rows[2][3] is True


def test_scd2_late_arriving_record(db_cursor):
    """Edge Case 5: Out-of-order record arriving with effective date in the past."""
    batch_late = "test_batch_late_arrival"

    db_cursor.execute("""
        INSERT INTO dim_customers (customer_id, first_name, last_name, email, phone, date_of_birth)
        VALUES ('C_UNIT_5', 'Late', 'Data', 'late@bank.in', '+91-9999999995', '1990-01-01');

        INSERT INTO dim_addresses (address_id, address_line_1, city, state, pincode)
        VALUES ('A_LATE_1', 'Old Addr', 'Udupi', 'Karnataka', '576101'),
               ('A_LATE_2', 'Mid Addr', 'Delhi', 'Delhi', '110001'),
               ('A_LATE_3', 'Current Addr', 'Bangalore', 'Karnataka', '560001');

        -- Warehouse already has Version 1 (2024 to 2026) and Version 3 (2026 to NULL)
        INSERT INTO dim_customer_addresses (customer_id, address_id, address_type, valid_from, valid_to, is_current)
        VALUES 
            ('C_UNIT_5', 'A_LATE_1', 'COMMUNICATION', '2024-01-01 00:00:00'::timestamp, '2026-01-01 00:00:00'::timestamp, FALSE),
            ('C_UNIT_5', 'A_LATE_3', 'COMMUNICATION', '2026-01-01 00:00:00'::timestamp, NULL, TRUE);

        -- Late arriving record effective 2025-06-01 arrives now
        INSERT INTO stg_raw_addresses (customer_id, address_id, address_type, effective_date, _source_batch)
        VALUES ('C_UNIT_5', 'A_LATE_2', 'COMMUNICATION', '2025-06-01 00:00:00', 'test_batch_late_arrival');
    """)

    process_scd2_addresses(db_cursor, batch_late)

    db_cursor.execute("""
        SELECT address_id, valid_from, valid_to, is_current
        FROM dim_customer_addresses
        WHERE customer_id = 'C_UNIT_5'
        ORDER BY valid_from ASC;
    """)
    rows = db_cursor.fetchall()

    assert len(rows) == 3
    # Version 1 adjusted to end when late record began
    assert rows[0][0] == "A_LATE_1"
    assert str(rows[0][1]) == "2024-01-01 00:00:00"
    assert str(rows[0][2]) == "2025-06-01 00:00:00"
    assert rows[0][3] is False

    # Inserted late record bounded by next warehouse date
    assert rows[1][0] == "A_LATE_2"
    assert str(rows[1][1]) == "2025-06-01 00:00:00"
    assert str(rows[1][2]) == "2026-01-01 00:00:00"
    assert rows[1][3] is False

    # Current active record remains untouched
    assert rows[2][0] == "A_LATE_3"
    assert str(rows[2][1]) == "2026-01-01 00:00:00"
    assert rows[2][2] is None
    assert rows[2][3] is True


def test_scd2_database_constraints(db_cursor):
    """Edge Case 6: Physical database constraints block illegal states."""
    db_cursor.execute("""
        INSERT INTO dim_customers (customer_id, first_name, last_name, email, phone, date_of_birth)
        VALUES ('C_UNIT_6', 'Constraint', 'Check', 'check@bank.in', '+91-9999999996', '1990-01-01');

        INSERT INTO dim_addresses (address_id, address_line_1, city, state, pincode)
        VALUES ('A_UNIT_6A', 'Addr A', 'City', 'State', '000000'),
               ('A_UNIT_6B', 'Addr B', 'City', 'State', '000000');

        INSERT INTO dim_customer_addresses (customer_id, address_id, address_type, valid_from, valid_to, is_current)
        VALUES ('C_UNIT_6', 'A_UNIT_6A', 'COMMUNICATION', '2024-01-01 00:00:00'::timestamp, NULL, TRUE);
    """)

    # Attempting to insert a 2nd active record must be rejected by partial unique index
    with pytest.raises(psycopg.errors.UniqueViolation):
        db_cursor.execute("""
            INSERT INTO dim_customer_addresses (customer_id, address_id, address_type, valid_from, valid_to, is_current)
            VALUES ('C_UNIT_6', 'A_UNIT_6B', 'COMMUNICATION', '2026-01-01 00:00:00'::timestamp, NULL, TRUE);
        """)
