from pyspark.sql import functions as F
from lab import build_data, compare_join_strategies


def test_broadcast_and_shuffle_joins_preserve_results(spark):
    fact, dim = build_data(spark, rows=10_000)
    shuffle_join, broadcast_join = compare_join_strategies(fact, dim)
    assert shuffle_join.count() == 10_000
    assert broadcast_join.count() == 10_000
    assert shuffle_join.select("order_id").distinct().count() == 10_000


def test_dataset_contains_a_deliberately_hot_key(spark):
    fact, _ = build_data(spark, rows=10_000)
    counts = {row["customer_id"]: row["count"] for row in fact.groupBy("customer_id").count().collect()}
    assert counts[1] == 9_000
    assert sum(counts.values()) == 10_000
