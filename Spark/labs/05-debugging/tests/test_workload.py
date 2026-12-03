from workload import build_dimension, build_skewed_fact


def test_workload_has_known_row_count_and_hot_key(spark):
    fact = build_skewed_fact(spark, rows=10_000)
    assert fact.count() == 10_000
    key_counts = {r["customer_id"]: r["count"] for r in fact.groupBy("customer_id").count().collect()}
    assert key_counts[1] == 9_000
    assert max(key_counts.values()) == 9_000


def test_join_plan_uses_shuffle_not_broadcast(spark):
    fact = build_skewed_fact(spark, rows=10_000)
    dim = build_dimension(spark)
    joined = fact.join(dim, "customer_id", "inner")

    # The lab deliberately disables auto-broadcast so the skewed key must pass
    # through a shuffle. This checks the plan, not elapsed time.
    plan = joined._jdf.queryExecution().executedPlan().toString()
    assert "Exchange" in plan
    assert "BroadcastHashJoin" not in plan
    assert "SortMergeJoin" in plan
