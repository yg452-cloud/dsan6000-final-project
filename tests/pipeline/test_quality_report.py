"""Tests for quality_report (owner A)."""

from pyspark.sql import SparkSession

from colombia_impo.common.tables import QUALITY_FLAG_COLUMNS
from colombia_impo.pipeline.quality_report import flag_counts_by_month, flagged_records


SCHEMA = "year int, month int, source_file string, hs2 string, " + ", ".join(
    f"{flag} boolean" for flag in QUALITY_FLAG_COLUMNS
)


def test_flag_counts_by_month_counts_each_flag(spark: SparkSession) -> None:
    data = spark.createDataFrame(
        [
            (2024, 1, "a.csv", "84", True, False, False),
            (2024, 1, "a.csv", "04", False, True, True),
            (2024, 2, "b.csv", "27", False, None, False),
        ],
        SCHEMA,
    )
    assert [tuple(row) for row in flag_counts_by_month(data).collect()] == [
        (2024, 1, 2, 1, 1, 1, 0), (2024, 2, 1, 0, 0, 0, 0)
    ]


def test_flag_counts_by_month_counts_invalid_hs2(spark: SparkSession) -> None:
    data = spark.createDataFrame(
        [
            (2023, 7, "a.csv", "8.", False, False, False),
            (2023, 7, "a.csv", None, False, False, False),
            (2023, 7, "a.csv", "00", False, False, False),
            (2023, 7, "a.csv", "84", False, False, False),
        ],
        SCHEMA,
    )
    assert flag_counts_by_month(data).first().invalid_hs2 == 3


def test_flagged_records_respects_limit_and_names_reason(spark: SparkSession) -> None:
    data = spark.createDataFrame(
        [
            (2024, 1, "a.csv", "84", True, False, False),
            (2024, 1, "b.csv", "84", True, True, True),
            (2024, 1, "c.csv", "84", False, False, False),
        ],
        SCHEMA,
    )
    capped = flagged_records(data, limit_per_flag=1).select("source_file", "flag").collect()
    assert {tuple(row) for row in capped} == {
        ("a.csv", "flag_nonpositive_value"),
        ("b.csv", "flag_invalid_month"),
        ("b.csv", "flag_placeholder_freight"),
    }
    assert flagged_records(data, limit_per_flag=None).count() == 4
