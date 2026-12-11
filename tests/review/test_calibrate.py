"""Tests for review.calibrate (owner C)."""

import pytest

from colombia_impo.review.calibrate import group_thresholds, level_name, thresholds_with_fallback

SCHEMA = "hs2 string, transport_mode string, residual double"
FALLBACK = [["hs2", "transport_mode"], ["transport_mode"]]


def _rows(spark):
    rows = [("01", "1", float(r)) for r in range(1, 101)]  # 100 rows, residuals 1..100
    rows += [("02", "1", 5.0), ("02", "1", 6.0)]           # small group
    rows += [(None, "1", 7.0)] * 5                          # missing key
    return spark.createDataFrame(rows, SCHEMA)


def test_group_thresholds_drops_small_groups(spark) -> None:
    """With min_records=3, a group of two rows is absent from the output."""
    out = group_thresholds(_rows(spark), ["hs2", "transport_mode"], 0.99, 3).collect()
    assert [(r.hs2, r.transport_mode, r.records) for r in out] == [("01", "1", 100)]


def test_group_thresholds_takes_residual_quantile(spark) -> None:
    row = group_thresholds(_rows(spark), ["hs2", "transport_mode"], 0.9, 3).first()
    assert row.threshold == pytest.approx(90.0)


def test_group_thresholds_skips_rows_with_missing_keys(spark) -> None:
    out = group_thresholds(_rows(spark), ["hs2"], 0.5, 3).collect()
    assert [r.hs2 for r in out] == ["01"]


def test_thresholds_with_fallback_records_rule_version(spark) -> None:
    """Every output row carries the rule_version passed in."""
    out = thresholds_with_fallback(_rows(spark), FALLBACK, 0.99, 3, "v9").collect()
    assert {r.rule_version for r in out} == {"v9"}


def test_thresholds_with_fallback_has_one_row_set_per_level(spark) -> None:
    out = thresholds_with_fallback(_rows(spark), FALLBACK, 0.99, 3, "v1")
    assert out.columns == ["level", "hs2", "transport_mode", "records", "threshold", "rule_version"]
    rows = {r.level: r for r in out.collect()}
    assert set(rows) == {"hs2+transport_mode", "transport_mode"}
    coarse = rows["transport_mode"]
    assert (coarse.hs2, coarse.transport_mode, coarse.records) == (None, "1", 107)


def test_level_name_joins_keys() -> None:
    assert level_name(["hs2", "origin_country"]) == "hs2+origin_country"


@pytest.mark.parametrize(("quantile", "min_records"), [(0.0, 3), (1.5, 3), (0.99, 0)])
def test_thresholds_reject_bad_params(spark, quantile, min_records) -> None:
    with pytest.raises(ValueError):
        thresholds_with_fallback(_rows(spark), FALLBACK, quantile, min_records, "v1")
