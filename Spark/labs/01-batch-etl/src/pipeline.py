from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
)

RAW_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("order_ts", StringType(), True),
    StructField("amount", StringType(), True),
    StructField("status", StringType(), True),
])


def read_orders(spark, input_path: str) -> DataFrame:
    """Read the CSV contract as strings so parsing and rejects are explicit."""
    return (spark.read
        .schema(RAW_SCHEMA)
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .csv(input_path))


def classify_orders(raw: DataFrame) -> DataFrame:
    """Type raw fields and retain a reason when a record is not publishable."""
    typed = raw.select(
        F.trim(F.col("order_id")).alias("order_id"),
        F.trim(F.col("customer_id")).alias("customer_id"),
        F.to_timestamp(F.col("order_ts")).alias("order_ts"),
        F.col("amount").alias("amount_raw"),
        F.expr("try_cast(amount AS DECIMAL(12, 2))").alias("amount"),
        F.upper(F.trim(F.col("status"))).alias("status"),
    )

    reasons = F.concat_ws("|",
        F.when(F.col("order_id").isNull() | (F.col("order_id") == ""), F.lit("missing_order_id")),
        F.when(F.col("customer_id").isNull() | (F.col("customer_id") == ""), F.lit("missing_customer_id")),
        F.when(F.col("order_ts").isNull(), F.lit("invalid_order_ts")),
        F.when(F.col("amount").isNull(), F.lit("invalid_amount")),
        F.when(F.col("amount") < 0, F.lit("negative_amount")),
        F.when(F.col("status").isNull() | ~F.col("status").isin("NEW", "PAID", "COMPLETE", "CANCELLED"), F.lit("invalid_status")),
    )
    return typed.withColumn("reject_reason", reasons)


def split_orders(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    classified = classify_orders(raw)
    valid = (classified.filter(F.col("reject_reason") == "")
        .drop("amount_raw", "reject_reason"))
    rejected = classified.filter(F.col("reject_reason") != "")
    return valid, rejected


def write_outputs(valid: DataFrame, rejected: DataFrame, output_root: str) -> None:
    valid.write.mode("overwrite").parquet(f"{output_root}/clean")
    rejected.write.mode("overwrite").parquet(f"{output_root}/quarantine")
