# Chronos

[![CI](https://github.com/Spidey173/Chronos/actions/workflows/ci.yml/badge.svg)](https://github.com/Spidey173/Chronos/actions/workflows/ci.yml)
[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)](pyproject.toml)
[![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-336791?logo=postgresql&logoColor=white)](#)
[![Ruff](https://img.shields.io/badge/code%20style-ruff-000000.svg)](https://github.com/astral-sh/ruff)

A batch banking data pipeline for data engineers and audit teams that versions customer address history, joins transactions to the address active at transaction time, and exports audit and geo-mismatch reports.

## Demo

> **TODO:** Add a screenshot or GIF of `python main.py --reset` output and a sample report from `data/gold/` (no live website or demo capture is included in this repository).

## Key Features

- **Accurate historical transaction audits:** Ties every transaction to the customer address that was active at that exact timestamp, even after later relocations.
- **Automated geo-mismatch and Customer 360 reports:** Flags physical ATM and POS transactions outside the customer's city at transaction time and exports audit, alert, and summary CSVs.
- **Safe, repeatable batch runs:** Skips unchanged batches automatically via SHA-256 directory checksums and rolls back failed batches with no partial writes.
- **Consistent timeline integrity:** Handles multiple moves in a single batch and late-arriving historical updates while enforcing at most one active address per customer and address type.

## Tech Stack

Python 3.10+ · PostgreSQL 16 · psycopg 3 · python-dotenv · Docker Compose · pytest · Ruff

## Quick Start

```bash
git clone https://github.com/Spidey173/Chronos.git && cd Chronos
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
cp .env.example .env
docker compose up -d db
python main.py --reset
```

| Variable | Description | Default (`.env.example`) |
| --- | --- | --- |
| `POSTGRES_HOST` | PostgreSQL host | `localhost` |
| `POSTGRES_PORT` | PostgreSQL port | `5433` |
| `POSTGRES_DB` | Database name | `chronos_warehouse` |
| `POSTGRES_USER` | Database user | `chronos` |
| `POSTGRES_PASSWORD` | Database password | `chronos_secure_password` |

See [docs/usage.md](docs/usage.md) for running everything in Docker Compose, executing tests, and CLI flags.

## Architecture

```mermaid
flowchart LR
    CSV["Bronze CSVs<br/>data/bronze/"] --> Ing["Bronze Loader<br/>src/ingestion/ingest_bronze.py"]
    Ing --> Stg["Staging Tables<br/>stg_raw_*"]
    Stg --> SCD["SCD Type 2 Engine<br/>src/transforms/scd2_engine.py"]
    SCD --> Silver["Silver Tables<br/>dim_* & fact_transactions"]
    Silver --> Gold["Gold Views<br/>sql/03_gold_queries.sql"]
    Gold --> Out["Gold CSVs & DQ Checks<br/>data/gold/"]
```

`src/pipeline.py` wraps each batch in a PostgreSQL transaction tracked by `batch_log`, running Bronze staging, Silver SCD Type 1/2 transformations, Gold analytical view creation, CSV export, and 4 automated data quality checks.

- [docs/design_notes.md](docs/design_notes.md) — Set-based SCD Type 2 SQL logic, out-of-order backfills, checksum idempotency, and DB constraints.
- [docs/benchmarks.md](docs/benchmarks.md) — Empirical PostgreSQL 16 throughput and `EXPLAIN (ANALYZE, BUFFERS)` query plans.
- [docs/usage.md](docs/usage.md) — Docker Compose run, Gold view definitions, tests, linting, and limitations.
