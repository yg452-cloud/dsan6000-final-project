"""Tests for sparse groups, coverage and heterogeneous grouping levels."""

import pytest

from colombia_impo.benchmark.group_compare import all_group_tables, group_burden


SCHEMA = "hs2 string, transport_mode string, freight_usd double, fob_usd double, net_weight_kg double"


def test_group_burden_marks_sparse_groups(spark):
    data = spark.createDataFrame([("84", "1", 1., 10., 1.), ("84", "4", 2., 20., 1.),
                                 (None, "1", 3., 30., 1.)], SCHEMA)
    rows = group_burden(data, ["hs2"], 2).collect()
    assert sum(r.records for r in rows) == 3
    assert sum(r.fob_share for r in rows) == pytest.approx(1)
    assert {r.hs2: r.is_sparse for r in rows} == {None: True, "84": False}


def test_all_group_tables_labels_levels(spark):
    data = spark.createDataFrame([("84", "1", 1., 10., 1.), ("84", "4", 2., 20., 1.)], SCHEMA)
    rows = all_group_tables(data, [["hs2"], ["hs2", "transport_mode"]], 2).collect()
    assert {r.level for r in rows} == {"hs2", "hs2+transport_mode"}
    assert len(rows) == 3
    assert next(r for r in rows if r.level == "hs2").transport_mode is None
    for level in {r.level for r in rows}:
        assert sum(r.fob_share for r in rows if r.level == level) == pytest.approx(1)


def test_invalid_group_settings_are_rejected(spark):
    data = spark.createDataFrame([], SCHEMA)
    for levels in [[], [["hs2"], ["hs2"]], [[]]]:
        with pytest.raises(ValueError):
            all_group_tables(data, levels, 30)
    with pytest.raises(ValueError):
        group_burden(data, ["hs2"], 0)
