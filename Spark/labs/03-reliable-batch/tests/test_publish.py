import pytest
from src.publish import publish_business_date


def test_republishing_same_interval_does_not_duplicate_rows(spark, tmp_path):
    output = str(tmp_path / "orders")
    batch = spark.createDataFrame([
        ("o-1", "2026-12-01", 12.50),
        ("o-2", "2026-12-01", 19.99),
    ], "order_id string, business_date string, amount decimal(12,2)")

    publish_business_date(batch, output)
    publish_business_date(batch, output)

    result = spark.read.parquet(output)
    assert result.count() == 2
    assert result.select("order_id").distinct().count() == 2


def test_invalid_batch_is_not_published(spark, tmp_path):
    output = str(tmp_path / "orders")
    invalid = spark.createDataFrame([
        ("o-1", "2026-12-01", -1.0),
    ], "order_id string, business_date string, amount double")
    with pytest.raises(ValueError, match="invalid business rows"):
        publish_business_date(invalid, output)
    assert not (tmp_path / "orders").exists()
