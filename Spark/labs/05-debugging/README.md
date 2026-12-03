# Lab 05 — Production Debugging: Skew, Plans, and Event Logs

## Goal

Run a deterministic workload with a hot join key, force a shuffle-based sort-merge join, capture an event log, and use the Spark UI to distinguish skew from a general resource bottleneck. The lab disables automatic broadcasting so the small dimension table cannot hide the shuffle being studied.

## Run

```bash
cd labs/05-debugging
python run.py
pytest -q
```

The job is configured with AQE disabled, `spark.sql.autoBroadcastJoinThreshold=-1`, and `spark.sql.join.preferSortMergeJoin=true`. The formatted plan should show `Exchange` and `SortMergeJoin`, not `BroadcastHashJoin`. The script waits after the job finishes so you can inspect the live UI at `http://localhost:4040`. Press Enter to stop it. Event logs are written under `outputs/event-logs/`.

## Diagnosis exercise

1. Open the SQL tab and identify the join and exchange operators.
2. Open the Stages tab and compare task duration, shuffle-read bytes, and spill across tasks.
3. Compare max, median, and p95 task metrics. A large gap suggests skew/stragglers; uniformly high values suggest a systemic cause.
4. Inspect the Executors tab for GC, failed tasks, and executor loss.
5. Change one item (AQE, partition count, pre-aggregation, or a skew strategy) and run again. Verify row count and join correctness before comparing runtime.
6. Record the Spark version, input rows, configuration, plan, task distribution, elapsed time, and root cause.

## Runbook template

- **Symptom:**
- **Impact / affected interval:**
- **Evidence:** stage ID, operator, task distribution, shuffle/spill/GC, logs:
- **Hypothesis:**
- **One change tested:**
- **Correctness check:**
- **Before/after measurement:**
- **Rollback / next action:**

This is a local diagnostic exercise. It teaches where to look; production remediation must be validated on the actual cluster manager, storage system, and data distribution.

## Project files

- [`run.py`](run.py)
- [`workload.py`](workload.py)
- [`tests/test_workload.py`](tests/test_workload.py)
