"""
Central Database Connection & Configuration Manager for Chronos.
Provides connections to PostgreSQL 16 using psycopg 3 and environment variables.
"""

import os
from collections.abc import Generator
from contextlib import contextmanager

import psycopg
from dotenv import load_dotenv

# Load .env file from project root if present
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
load_dotenv(os.path.join(BASE_DIR, ".env"))


def get_connection_params() -> dict:
    """Returns database connection parameters from environment variables."""
    return {
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5433")),
        "dbname": os.getenv("POSTGRES_DB", "chronos_warehouse"),
        "user": os.getenv("POSTGRES_USER", "chronos"),
        "password": os.getenv("POSTGRES_PASSWORD", "chronos_secure_password"),
    }


def get_connection(autocommit: bool = False, row_factory=None) -> psycopg.Connection:
    """Establishes and returns a connection to PostgreSQL."""
    params = get_connection_params()
    conn = psycopg.connect(**params, autocommit=autocommit, row_factory=row_factory)
    return conn


@contextmanager
def get_db_cursor(commit: bool = True) -> Generator[psycopg.Cursor, None, None]:
    """Context manager for acquiring a cursor, auto-committing or rolling back."""
    conn = get_connection(autocommit=False)
    cursor = conn.cursor()
    try:
        yield cursor
        if commit:
            conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        conn.close()
