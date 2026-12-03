from pyspark.sql import DataFrame, SparkSession, functions as F


def build_skewed_fact(spark: SparkSession, rows: int = 500_000) -> DataFrame:
    """Return a deterministic fact set where 90% of records share key 1."""
    hot_rows = int(rows * 0.90)
    return (spark.range(0, rows, 1, numPartitions=32)
        .withColumnRenamed("id", "order_id")
        .withColumn("customer_id",
            F.when(F.col("order_id") < hot_rows, F.lit(1))
             .otherwise((F.col("order_id") % 999 + 2).cast("long")))
        .withColumn("amount", (F.col("order_id") % 100).cast("long")))


def build_dimension(spark: SparkSession) -> DataFrame:
    return (spark.range(1, 1001)
        .withColumnRenamed("id", "customer_id")
        .withColumn("segment", F.when(F.col("customer_id") % 2 == 0, "even").otherwise("odd")))
