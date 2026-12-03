import argparse
import json
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DoubleType, StringType, StructField, StructType, TimestampType,
)

BASE = Path(__file__).resolve().parent
INPUT = BASE / "inputs"
OUTPUT = BASE / "outputs" / "windowed"
CHECKPOINT = BASE / "checkpoints" / "orders-stream"

SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("user_id", StringType(), True),
    StructField("event_ts", TimestampType(), True),
    StructField("amount", DoubleType(), True),
])


def _write_json(name: str, rows: list[dict]) -> None:
    INPUT.mkdir(parents=True, exist_ok=True)
    path = INPUT / name
    if path.exists():
        return
    path.write_text("\n".join(json.dumps(row) for row in rows) + "\n", encoding="utf-8")
    # FileStreamSource orders discovered files by modification time. A small
    # increment makes the intended one-file-per-trigger sequence deterministic.
    now = time.time_ns()
    path.touch()
    import os
    os.utime(path, ns=(now, now))
    time.sleep(0.03)


def prepare_phase(phase: int) -> None:
    if phase == 1:
        _write_json("01-base-events.json", [
            {"event_id": "e-1", "user_id": "u-1", "event_ts": "2026-12-01T12:01:00", "amount": 10.0},
            {"event_id": "e-1", "user_id": "u-1", "event_ts": "2026-12-01T12:01:00", "amount": 10.0},
            {"event_id": "e-2", "user_id": "u-1", "event_ts": "2026-12-01T12:02:00", "amount": 15.0},
        ])
        _write_json("02-advance-watermark.json", [
            {"event_id": "e-3", "user_id": "u-2", "event_ts": "2026-12-01T12:20:00", "amount": 5.0},
        ])
    elif phase == 2:
        if not CHECKPOINT.exists():
            raise RuntimeError("Run phase 1 first so the checkpoint exists.")
        _write_json("03-deliberately-late.json", [
            {"event_id": "e-late", "user_id": "u-1", "event_ts": "2026-12-01T12:03:00", "amount": 100.0},
        ])
        _write_json("04-new-window.json", [
            {"event_id": "e-4", "user_id": "u-2", "event_ts": "2026-12-01T12:30:00", "amount": 7.0},
        ])
        _write_json("05-advance-again.json", [
            {"event_id": "e-5", "user_id": "u-3", "event_ts": "2026-12-01T12:45:00", "amount": 2.0},
        ])
    else:
        raise ValueError("phase must be 1 or 2")


def run_query(spark: SparkSession) -> None:
    events = (spark.readStream
        .schema(SCHEMA)
        .option("maxFilesPerTrigger", 1)
        .json(str(INPUT)))

    aggregated = (events
        .withWatermark("event_ts", "5 minutes")
        .dropDuplicates(["event_id", "event_ts"])
        .groupBy(F.window("event_ts", "5 minutes"), "user_id")
        .agg(
            F.sum("amount").alias("total_amount"),
            F.count("*").alias("event_count"),
        ))

    query = (aggregated.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", str(OUTPUT))
        .option("checkpointLocation", str(CHECKPOINT))
        .trigger(availableNow=True)
        .start())
    query.awaitTermination()
    if query.exception() is not None:
        raise RuntimeError(f"Streaming query failed: {query.exception()}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--phase", type=int, choices=(1, 2), required=True)
    args = parser.parse_args()
    prepare_phase(args.phase)
    spark = (SparkSession.builder
        .master("local[2]")
        .appName(f"lab-04-streaming-phase-{args.phase}")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate())
    try:
        run_query(spark)
        print(f"phase={args.phase}")
        print(f"checkpoint={CHECKPOINT}")
        if OUTPUT.exists():
            spark.read.parquet(str(OUTPUT)).orderBy("window.start", "user_id").show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
