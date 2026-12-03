from pathlib import Path
from pyspark.sql import SparkSession
from src.publish import publish_business_date

BASE = Path(__file__).resolve().parent
OUTPUT = str(BASE / "outputs" / "orders")


def main() -> None:
    spark = (SparkSession.builder.master("local[2]")
        .appName("lab-03-reliable-batch")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate())
    try:
        batch = spark.createDataFrame([
            ("o-1", "2026-12-01", 120.50),
            ("o-2", "2026-12-01", 19.99),
        ], "order_id string, business_date string, amount decimal(12,2)")
        publish_business_date(batch, OUTPUT)
        published = spark.read.parquet(OUTPUT)
        print(f"published_rows={published.count()}")
        published.orderBy("order_id").show(truncate=False)
        print("Run this script again. The row count should remain 2, not grow to 4.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
