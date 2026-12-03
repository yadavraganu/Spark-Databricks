# Lab 02 — Join Strategy and Skew Investigation

## Goal

Generate a fact dataset where 90% of rows share one key. Compare a shuffle join with a broadcast-hinted join, inspect the physical plans, and validate cardinality.

## Run

```bash
cd labs/02-join-performance
python run.py
pytest -q
```

## Expected observations

- The fact dataset has 200,000 rows; 180,000 use `customer_id=1`.
- With automatic broadcast disabled and AQE disabled for the baseline run, the unhinted join should use a shuffle-based strategy (confirm the actual operator in the printed plan; planner choices can vary by Spark release).
- The broadcast-hinted join should show a broadcast exchange and broadcast join operator when supported by the join shape.
- Both results should contain the same 200,000 matching fact rows.

## Investigation tasks

1. Compare `Exchange`, sort, and join operators in the formatted plans.
2. Compare task shuffle-read size and task-duration distribution in the Spark UI.
3. Enable AQE and repeat. Confirm from the executed plan whether Spark adapted the join or handled skew.
4. Explain why a broadcast hint is not automatically safe for a large build side.
5. Record timing only after repeated runs with stable input, cluster, and cache state. The point is to learn plan interpretation, not to claim a local timing benchmark represents production.

## Project files

- [`run.py`](run.py)
- [`lab.py`](lab.py)
- [`tests/test_join.py`](tests/test_join.py)
