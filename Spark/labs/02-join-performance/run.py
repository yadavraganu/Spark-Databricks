from pyspark.sql import SparkSession, functions as F
from lab import build_data, compare_join_strategies


def main() -> None:
    spark = (SparkSession.builder
        .master("local[2]")
        .appName("lab-02-join-performance")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.join.preferSortMergeJoin", "true")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate())
    try:
        fact, dim = build_data(spark)
        print("Top customer keys in fact:")
        fact.groupBy("customer_id").count().orderBy(F.desc("count")).show(5)

        shuffle_join, broadcast_join = compare_join_strategies(fact, dim)
        print("Shuffle-join physical plan:")
        shuffle_join.explain("formatted")
        shuffle_count = shuffle_join.count()

        print("Broadcast-hinted physical plan:")
        broadcast_join.explain("formatted")
        broadcast_count = broadcast_join.count()

        print(f"fact_rows={fact.count()}")
        print(f"shuffle_join_rows={shuffle_count}")
        print(f"broadcast_join_rows={broadcast_count}")
        assert shuffle_count == broadcast_count
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
