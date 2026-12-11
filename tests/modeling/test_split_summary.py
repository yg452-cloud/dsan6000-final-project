"""Tests for modeling.split_summary (owner C)."""

from colombia_impo.modeling.split_summary import split_records

SCHEMA = "fech_year int, fech_month int, net_weight_kg double, fob_usd double, freight_usd double"
PARAMS = {"train_years": [2022], "validation_years": [2023], "holdout_years": [2024]}


def test_split_records_counts_eligible_rows_per_split(spark) -> None:
    """Counts use the same eligible filter and fech_year split as training."""
    rows = [(2022, 1, 1.0, 1.0, 1.0)] * 3 + [(2022, 1, 0.0, 1.0, 1.0)]  # one ineligible
    rows += [(2023, 5, 1.0, 1.0, 1.0)] * 2 + [(2024, 12, 1.0, 1.0, 1.0)]
    df = spark.createDataFrame(rows, SCHEMA)
    assert split_records(df, PARAMS) == [
        {"split": "train", "years": "2022", "records": 3},
        {"split": "validation", "years": "2023", "records": 2},
        {"split": "holdout", "years": "2024", "records": 1},
    ]
