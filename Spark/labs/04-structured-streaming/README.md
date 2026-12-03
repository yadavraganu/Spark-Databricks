# Lab 04 — Structured Streaming: Watermark, State, and Checkpoint Recovery

## Goal

Run a bounded file-source stream in two phases using the same checkpoint. The query parses event time, deduplicates events within watermark scope, groups events into five-minute windows, and appends finalized windows to Parquet.

## Run in order

```bash
cd labs/04-structured-streaming
python run_stream.py --phase 1
python run_stream.py --phase 2
pytest -q
```

Phase 1 writes an initial event file and then a newer event file to advance event time. Phase 2 adds an event that is intentionally older than the checkpointed watermark, followed by newer events. The same checkpoint is reused across both invocations.

## Expected observations

- The duplicate `e-1` event is counted once.
- A completed five-minute window for `u-1` is written after event-time progress advances far enough.
- The phase-2 event at `12:03` is beyond the prior five-minute watermark and should not be included in the result.
- The new `12:30` window is finalized after the `12:45` event advances the watermark.
- The `checkpoints/orders-stream/` directory records query progress/state; `outputs/windowed/` contains committed output files.

Watermark progress is based on observed event time, not wall-clock time. Output timing can vary slightly with the micro-batch/no-data-batch progression; inspect the query progress and final output rather than assuming a fixed number of internal batches.

## Reset

Delete both `inputs/`, `outputs/`, and `checkpoints/` before beginning again. Never delete or reuse a production checkpoint casually: it is part of the query's recovery state.

## Scope and guarantee

This lab uses Spark's file source and Parquet file sink to teach checkpointed progress, watermark behavior, and restart. It does not claim Kafka end-to-end exactly-once effects. A production guarantee also depends on source retention/replay and sink commit/idempotency semantics. See Guide 08 and Guide 09.

## Project files

- [`run_stream.py`](run_stream.py)
- [`tests/test_streaming.py`](tests/test_streaming.py)
