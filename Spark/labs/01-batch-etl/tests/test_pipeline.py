from decimal import Decimal
from pyspark.sql.types import DecimalType
from src.pipeline import split_orders


def test_valid_and_rejected_rows_are_separated(spark):
    raw = spark.createDataFrame([
        (" o-1 ", "c-1", "2026-12-01 10:00:00", "12.50", "paid"),
        ("o-2", "c-2", "2026-12-01 10:01:00", "not-a-number", "paid"),
        ("", "c-3", "2026-12-01 10:02:00", "5.00", "new"),
        ("o-4", "c-4", "2026-12-01 10:03:00", "5.00", None),
        ("o-5", "c-5", "2026-12-01 10:04:00", "-1.00", "paid"),
        ("o-6", "c-6", "2026-12-01 10:05:00", "999999999999999999999999.99", "paid"),
    ], "order_id string, customer_id string, order_ts string, amount string, status string")

    valid, rejected = split_orders(raw)
    rows = valid.collect()  # Bounded unit-test fixture only.

    assert len(rows) == 1
    assert rows[0]["order_id"] == "o-1"
    assert rows[0]["amount"] == Decimal("12.50")
    assert isinstance(valid.schema["amount"].dataType, DecimalType)
    assert rejected.count() == 5
    assert {r["reject_reason"] for r in rejected.select("reject_reason").collect()} == {"invalid_amount", "missing_order_id", "invalid_status", "negative_amount"}


def test_empty_input_returns_empty_outputs(spark):
    raw = spark.createDataFrame([], "order_id string, customer_id string, order_ts string, amount string, status string")
    valid, rejected = split_orders(raw)
    assert valid.count() == 0
    assert rejected.count() == 0
