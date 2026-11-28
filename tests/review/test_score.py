"""Tests for review.score (owner C)."""

import math

import pytest

from colombia_impo.common.tables import QUALITY_FLAG_COLUMNS
from colombia_impo.review.calibrate import thresholds_with_fallback
from colombia_impo.review.score import REVIEW_COLUMNS, assign_thresholds, parse_months, review_list

FALLBACK = [["hs2", "origin_country", "transport_mode"], ["hs2", "transport_mode"], ["transport_mode"]]
CAL_SCHEMA = "hs2 string, origin_country string, transport_mode string, residual double"
PRED_SCHEMA = ("source_file string, year int, month int, hs2 string, origin_country string, "
               "transport_mode string, freight_usd double, prediction double, residual double, "
               + ", ".join(f"{flag} boolean" for flag in QUALITY_FLAG_COLUMNS))


def _thresholds(spark):
    rows = [("01", "CHN", "1", 0.5)] * 5          # fine group, threshold 0.5
    rows += [("01", "USA", "1", 1.0)] * 2         # too small at the fine level
    rows += [("02", "CHN", "4", 2.0)] * 5         # only used by mode 4
    return thresholds_with_fallback(spark.createDataFrame(rows, CAL_SCHEMA), FALLBACK, 0.5, 3, "v1")


def _pred(spark, rows):
    flags = (False,) * len(QUALITY_FLAG_COLUMNS)
    return spark.createDataFrame(
        [("f", 2024, 11, hs2, country, mode, 10.0, math.log1p(10.0) - residual, residual, *flags)
         for hs2, country, mode, residual in rows], PRED_SCHEMA)


def test_assign_thresholds_falls_back_to_coarser_level(spark) -> None:
    """A record whose fine group has no threshold gets the hs2+transport_mode threshold."""
    scored = assign_thresholds(_pred(spark, [("01", "USA", "1", 0.0)]), _thresholds(spark), FALLBACK).first()
    assert scored.level == "hs2+transport_mode"
    assert scored.group_records == 7
    assert scored.rule_version == "v1"


def test_assign_thresholds_prefers_finest_level(spark) -> None:
    scored = assign_thresholds(_pred(spark, [("01", "CHN", "1", 0.0)]), _thresholds(spark), FALLBACK).first()
    assert (scored.level, scored.group_records, scored.threshold) == (
        "hs2+origin_country+transport_mode", 5, pytest.approx(0.5))


def test_assign_thresholds_leaves_unmatched_rows_without_threshold(spark) -> None:
    preds = _pred(spark, [("99", "XXX", "7", 5.0)])
    scored = assign_thresholds(preds, _thresholds(spark), FALLBACK)
    row = scored.first()
    assert row.level is None and row.threshold is None
    assert review_list(scored).count() == 0


def test_assign_thresholds_keeps_row_count(spark) -> None:
    preds = _pred(spark, [("01", "CHN", "1", 0.0), ("01", "USA", "1", 0.0), ("99", "XXX", "7", 0.0)])
    assert assign_thresholds(preds, _thresholds(spark), FALLBACK).count() == 3


def test_review_list_keeps_only_records_above_threshold(spark) -> None:
    """Residuals 0.5 and 2.0 with threshold 1.0 -> one record listed."""
    thresholds = thresholds_with_fallback(
        spark.createDataFrame([("01", "CHN", "1", 1.0)] * 3, CAL_SCHEMA), FALLBACK, 0.5, 3, "v1")
    preds = _pred(spark, [("01", "CHN", "1", 0.5), ("01", "CHN", "1", 2.0)])
    listed = review_list(assign_thresholds(preds, thresholds, FALLBACK)).collect()
    assert [row.residual for row in listed] == [2.0]
    assert tuple(listed[0].asDict()) == REVIEW_COLUMNS
    assert listed[0].predicted_freight_usd == pytest.approx(math.expm1(math.log1p(10.0) - 2.0))


def test_parse_months() -> None:
    assert parse_months(["2024-11", "2024-01"]) == [(2024, 1), (2024, 11)]
    for bad in (["2024-13"], ["2024/11"], []):
        with pytest.raises(ValueError):
            parse_months(bad)
