"""Tests for review.examples (owner C)."""

import pytest

from colombia_impo.review.examples import EXAMPLE_COLUMNS, listing_rate, pick_examples

LISTED_SCHEMA = ("source_file string, year int, month int, hs2 string, origin_country string, "
                 "transport_mode string, freight_usd double, predicted_freight_usd double, "
                 "residual double, threshold double, level string, group_records long, "
                 "flag_nonpositive_value boolean, flag_invalid_month boolean, "
                 "flag_placeholder_freight boolean, rule_version string")


def _listed(spark, rows, predicted=10.0):
    return spark.createDataFrame(
        [("f", 2024, month, "01", "CHN", "1", 100.0, predicted, residual, threshold, level, 50,
          False, False, False, "v1")
         for month, level, residual, threshold in rows], LISTED_SCHEMA)


def test_pick_examples_keeps_largest_excess_per_level(spark) -> None:
    """Each level keeps its records with the largest residual - threshold, largest first."""
    listed = _listed(spark, [
        (1, "fine", 2.0, 1.0),   # excess 1.0
        (1, "fine", 4.0, 1.0),   # excess 3.0
        (2, "fine", 3.0, 1.0),   # excess 2.0
        (1, "coarse", 1.5, 1.0),  # excess 0.5
    ])
    rows = pick_examples(listed, per_level=2).collect()
    assert [(row.level, row.excess) for row in rows] == [
        ("coarse", 0.5), ("fine", 3.0), ("fine", 2.0),
    ]


def test_pick_examples_drops_source_file(spark) -> None:
    """The report table has no file path column."""
    columns = pick_examples(_listed(spark, [(1, "fine", 2.0, 1.0)]), per_level=1).columns
    assert columns == list(EXAMPLE_COLUMNS)
    assert "source_file" not in columns


def test_pick_examples_rejects_nonpositive_count(spark) -> None:
    with pytest.raises(ValueError):
        pick_examples(_listed(spark, [(1, "fine", 2.0, 1.0)]), per_level=0)


def test_listing_rate_divides_listed_by_scored_per_month(spark) -> None:
    """Months with no listed record still appear, with zero listed."""
    listed = _listed(spark, [(1, "fine", 2.0, 1.0), (1, "coarse", 2.0, 1.0)])
    scored = spark.createDataFrame([(2024, 1, 200), (2024, 2, 100)], "year int, month int, scored long")
    rows = listing_rate(listed, scored).collect()
    assert [(row.month, row.listed, row.scored, row.listed_share) for row in rows] == [
        (1, 2, 200, 0.01), (2, 0, 100, 0.0),
    ]


def test_listing_rate_counts_near_zero_predictions(spark) -> None:
    """listed_near_zero counts listed records whose predicted freight is below one dollar."""
    listed = _listed(spark, [(1, "fine", 2.0, 1.0)]).unionByName(
        _listed(spark, [(1, "fine", 2.0, 1.0), (1, "fine", 2.0, 1.0)], predicted=-0.3))
    scored = spark.createDataFrame([(2024, 1, 300), (2024, 2, 100)], "year int, month int, scored long")
    rows = listing_rate(listed, scored).collect()
    assert [(row.month, row.listed, row.listed_near_zero) for row in rows] == [(1, 3, 2), (2, 0, 0)]
