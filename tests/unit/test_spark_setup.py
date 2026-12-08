"""Smoke test for the local Spark + chispa setup.

Catches a broken toolchain (Java, pyspark/Python mismatch) before the real
transform tests in later steps fail for confusing reasons.
"""

from chispa import assert_df_equality
from pyspark.sql import functions as F


def test_local_spark_runs_a_groupby(spark):
    df = spark.createDataFrame(
        [("m1", 100), ("m1", 50), ("m2", 70)],
        "merchant_id string, amount_paise long",
    )
    actual = df.groupBy("merchant_id").agg(F.sum("amount_paise").alias("total_paise"))
    expected = spark.createDataFrame(
        [("m1", 150), ("m2", 70)],
        "merchant_id string, total_paise long",
    )
    assert_df_equality(actual, expected, ignore_row_order=True, ignore_nullable=True)
