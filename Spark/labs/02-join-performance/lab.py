from pyspark.sql import DataFrame, SparkSession, functions as F


def build_data(spark: SparkSession, rows: int = 200_000) -> tuple[DataFrame, DataFrame]:
    fact = (spark.range(0, rows, 1, numPartitions=16)
        .withColumnRenamed("id", "order_id")
        .withColumn("customer_id",
            F.when(F.col("order_id") < int(rows * 0.90), F.lit(1))
             .otherwise((F.col("order_id") % 1000 + 2).cast("long")))
        .withColumn("amount", (F.col("order_id") % 100).cast("decimal(10,2)")))
    dim = (spark.range(1, 1002)
        .withColumnRenamed("id", "customer_id")
        .withColumn("segment", F.when(F.col("customer_id") % 2 == 0, "even").otherwise("odd")))
    return fact, dim


def compare_join_strategies(fact: DataFrame, dim: DataFrame) -> tuple[DataFrame, DataFrame]:
    shuffle_join = fact.join(dim, on="customer_id", how="inner")
    broadcast_join = fact.join(F.broadcast(dim), on="customer_id", how="inner")
    return shuffle_join, broadcast_join
