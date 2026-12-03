from pyspark.sql import DataFrame, functions as F


def validate_batch(df: DataFrame) -> None:
    required = {"order_id", "business_date", "amount"}
    missing = required.difference(df.columns)
    if missing:
        raise ValueError(f"Missing required columns: {sorted(missing)}")

    invalid = df.filter(
        F.col("order_id").isNull()
        | (F.trim(F.col("order_id")) == "")
        | F.col("business_date").isNull()
        | F.col("amount").isNull()
        | (F.col("amount") < 0)
    ).limit(1).count()
    if invalid:
        raise ValueError("Batch contains invalid business rows")

    duplicate_key = (df.groupBy("order_id").count()
        .filter(F.col("count") > 1).limit(1).count())
    if duplicate_key:
        raise ValueError("Batch contains duplicate order_id values")


def publish_business_date(df: DataFrame, output_path: str) -> None:
    """Replace only partitions present in this batch (not a universal transaction)."""
    validate_batch(df)
    spark = df.sparkSession
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    (df.write
        .mode("overwrite")
        .partitionBy("business_date")
        .parquet(output_path))
