from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from workload import build_dimension, build_skewed_fact

BASE = Path(__file__).resolve().parent
EVENT_LOGS = BASE / "outputs" / "event-logs"


def main() -> None:
    EVENT_LOGS.mkdir(parents=True, exist_ok=True)
    event_log_uri = EVENT_LOGS.resolve().as_uri()
    spark = (SparkSession.builder
        .master("local[4]")
        .appName("lab-05-debugging-skew")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", event_log_uri)
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.join.preferSortMergeJoin", "true")
        .config("spark.sql.shuffle.partitions", "32")
        .getOrCreate())
    try:
        fact = build_skewed_fact(spark)
        dim = build_dimension(spark)
        print("Largest keys in the fact data:")
        fact.groupBy("customer_id").count().orderBy(F.desc("count")).show(5)

        joined = fact.join(dim, "customer_id", "inner")
        print("Join settings: AQE=false, autoBroadcastJoinThreshold=-1, preferSortMergeJoin=true")
        print("Formatted physical plan (expect Exchange + SortMergeJoin, not BroadcastHashJoin):")
        joined.explain("formatted")
        output_count = joined.count()
        print(f"input_rows={fact.count()}")
        print(f"joined_rows={output_count}")
        print("Spark UI: http://localhost:4040 (while this process is active)")
        print(f"Event logs: {EVENT_LOGS}")
        input("Press Enter after inspecting the Spark UI to stop the application... ")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
