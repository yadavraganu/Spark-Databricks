# Lab 01 — Production-Style Batch ETL

## Goal

Read a small CSV dataset with an explicit schema, parse timestamps and decimals, quarantine invalid records with a reason, and write clean/quarantine outputs as Parquet.

## Run

```bash
cd labs/01-batch-etl
python run.py
pytest -q
```

## Expected result

- `accepted_rows=2`
- `quarantined_rows=3`
- Clean output contains `o-1001` and `o-1004` with `amount` as `decimal(12,2)`.
- Quarantine contains `o-1002` (`invalid_amount`), `o-1003` (`missing_customer_id`), and `o-1005` (`invalid_order_ts`).
- Parquet outputs are written to `outputs/clean/` and `outputs/quarantine/`.

## What to inspect

- Why the input schema uses strings for raw CSV values and performs explicit parsing.
- Why invalid rows are retained with a reason rather than silently dropped.
- Why decimal is used for money rather than binary floating point.
- Why the demo collects only small test fixtures and writes production outputs distributed.

## Production extension

Add a stable `business_date`, schema version, source file/run identifier, uniqueness and reconciliation checks, and a transactional publish step. Keep raw landing immutable so quarantined records can be corrected and replayed.

## Project files

- [`run.py`](run.py)
- [`src/pipeline.py`](src/pipeline.py)
- [`tests/test_pipeline.py`](tests/test_pipeline.py)
- [`data/orders.csv`](data/orders.csv)


## Why the decimal parse uses `try_cast`

The raw CSV keeps `amount` as a string. The pipeline uses SQL `try_cast` to produce `decimal(12,2)`. A malformed or out-of-range value becomes `NULL` and is assigned the `invalid_amount` reason. This is intentional: Spark 4 uses ANSI behavior by default, so a plain cast can fail the whole query instead of allowing row-level quarantine.
