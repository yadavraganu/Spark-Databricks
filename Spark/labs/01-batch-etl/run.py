from pathlib import Path
from pyspark.sql import SparkSession
from src.pipeline import read_orders, split_orders, write_outputs

BASE = Path(__file__).resolve().parent


def main() -> None:
    spark = (SparkSession.builder
        .master("local[2]")
        .appName("lab-01-batch-etl")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate())
    try:
        raw = read_orders(spark, str(BASE / "data" / "orders.csv"))
        clean, quarantine = split_orders(raw)
        clean_count = clean.count()
        rejected_count = quarantine.count()
        write_outputs(clean, quarantine, str(BASE / "outputs"))
        print(f"accepted_rows={clean_count}")
        print(f"quarantined_rows={rejected_count}")
        print("clean schema:")
        clean.printSchema()
        print("clean preview:")
        clean.orderBy("order_id").show(truncate=False)
        print("quarantine preview:")
        quarantine.select("order_id", "reject_reason").orderBy("order_id").show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
