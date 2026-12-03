# Apache Spark Practical Labs

These five self-contained projects accompany the 15-guide Apache Spark curriculum. They emphasize correctness, practical development, and evidence-based debugging rather than API memorization.

## Environment

- Python 3.11 or newer for the Spark 4.3.0 baseline.
- Java 17 or newer, with `JAVA_HOME` set.
- `pip install -r requirements.txt` from this directory.
- Spark 3.5.10 can be used for the core batch labs where the API is compatible; use Spark 4.3.0 for the current reference and check individual lab notes for streaming/version-sensitive behavior.

Run each lab from its own directory. The labs use local mode to make them reproducible on one machine. Local mode does not simulate a real cluster's network, object store, security, or executor isolation.

## Lab index

| Lab | Focus | Run |
|---|---|---|
| [01 — Batch ETL](01-batch-etl/README.md) | Explicit schemas, typed transformations, quarantine, Parquet, unit tests | `python run.py` |
| [02 — Join performance](02-join-performance/README.md) | Shuffle vs broadcast join, key skew, plan and cardinality evidence | `python run.py` |
| [03 — Reliable batch](03-reliable-batch/README.md) | Deterministic partition replacement and idempotent reruns | `python run.py` twice |
| [04 — Structured Streaming](04-structured-streaming/README.md) | Event time, watermark, deduplication, checkpoint reuse and restart | `python run_stream.py --phase 1`, then `--phase 2` |
| [05 — Debugging](05-debugging/README.md) | Skew reproduction, Spark UI, event logs, diagnosis and runbook | `python run.py` |

The pinned dependency list is in [`requirements.txt`](requirements.txt). Each project folder contains the runnable application, focused tests, a README, and any sample data required by that exercise.

Run a lab's tests from its directory:

```bash
pytest -q
```

## Measurement discipline

For every performance experiment, record the Spark/Python/Java versions, input rows and bytes, cluster shape, relevant configuration, output correctness checks, elapsed time, shuffle read/write, spill, and task-duration distribution. Do not claim a tuning improvement from one uncontrolled local run.

## Reset outputs

Each lab writes under its own `outputs/` directory. Delete that directory to reset local artifacts. Lab 04 also uses a checkpoint; delete both its `outputs/` directory and `checkpoints/` directory to start the streaming exercise from scratch.
