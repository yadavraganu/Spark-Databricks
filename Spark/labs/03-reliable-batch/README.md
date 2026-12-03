# Lab 03 — Reliable Batch Publication and Reruns

## Goal

Demonstrate a deterministic rerun strategy for a date-partitioned Parquet output: validate the batch first, then replace the business-date partition represented by the batch.

## Run

```bash
cd labs/03-reliable-batch
python run.py
python run.py
pytest -q
```

The published row count should remain `2` after both runs. The test suite also proves that an invalid batch is rejected before the output path is created.

## Important correctness boundary

This generic Parquet example demonstrates idempotent replacement of the same partition in a controlled filesystem. It does **not** promise a multi-file atomic transaction or concurrent-writer isolation on every filesystem/object store. Production options include a table format with documented transactional `MERGE`/overwrite semantics, or a storage-specific staged publish/manifest protocol. Test the chosen commit protocol and failure window explicitly.

## Interview discussion

Explain the difference between a Spark task retry and a full application rerun. State the business key, input interval, validation conditions, partition replacement behavior, transaction boundary, and what happens if the driver fails while publishing.

## Project files

- [`run.py`](run.py)
- [`src/publish.py`](src/publish.py)
- [`tests/test_publish.py`](tests/test_publish.py)
