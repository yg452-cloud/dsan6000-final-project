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


ANNUAL_SCHEMA = ("fech_year int, fech_month int, hs2 string, transport_mode string, "
                 "freight_usd double, fob_usd double, net_weight_kg double")


def annual_sample(spark):
    return spark.createDataFrame([
        (2012, 1, "02", "1", 10., 100., 10.), (2012, 2, "02", "4", 90., 300., 30.),
        (2012, 1, "03", "1", 5., 100., 10.), (2013, 1, "02", "1", 20., 100., 10.),
        (2013, 1, "03", "4", 30., 100., 10.), (2013, 1, None, "1", 20., 200., 20.),
        (2025, 1, "02", "1", 1., 1., 1.), (2013, 13, "02", "1", 1., 1., 1.),
        (2013, 1, "02", "1", 0., 100., 1.),
    ], ANNUAL_SCHEMA)


def test_annual_groups_use_annual_weights_and_support(spark):
    from colombia_impo.benchmark.group_compare import annual_group_tables

    rows = annual_group_tables(annual_sample(spark), [["hs2"]], 2).collect()
    by_key = {(r.fech_year, r.hs2): r for r in rows}
    assert by_key[2012, "02"].overall_burden == pytest.approx(100 / 400)
    assert by_key[2012, "02"].fob_share == pytest.approx(.8)
    assert not by_key[2012, "02"].is_sparse
    assert by_key[2013, "02"].fob_share == pytest.approx(.25)
    assert by_key[2013, "02"].is_sparse
    assert by_key[2013, None].records == 1
    assert (2012, None) not in by_key  # No invented zero observations.
    assert sum(r.records for r in rows) == 6  # Shared eligibility rules.


def test_annual_levels_cover_each_year_and_keep_pooled_api(spark):
    from colombia_impo.benchmark.group_compare import annual_group_tables
    from colombia_impo.common.sample import eligible

    data = annual_sample(spark)
    levels = [["hs2"], ["hs2", "transport_mode"]]
    annual = annual_group_tables(data, levels, 2).collect()
    for year in (2012, 2013):
        for level in ("hs2", "hs2+transport_mode"):
            rows = [r for r in annual if r.fech_year == year and r.level == level]
            assert sum(r.records for r in rows) == 3
            assert sum(r.fob_share for r in rows) == pytest.approx(1)
    assert all(r.transport_mode is None for r in annual if r.level == "hs2")
    pooled = all_group_tables(eligible(data), [["hs2"]], 2)
    assert "fech_year" not in pooled.columns
    assert pooled.where("hs2 = '02'").first().records == 3


@pytest.mark.parametrize("levels,minimum", [([], 2), ([[]], 2), ([["hs2"], ["hs2"]], 2),
                                              ([["hs2", "hs2"]], 2), ([["fech_year"]], 2),
                                              ([["hs2"]], 0)])
def test_annual_groups_reject_invalid_settings(spark, levels, minimum):
    from colombia_impo.benchmark.group_compare import annual_group_tables

    with pytest.raises(ValueError):
        annual_group_tables(annual_sample(spark), levels, minimum)


def test_annual_cli_writes_separate_outputs_and_fixed_group_selection(spark, tmp_path, monkeypatch):
    """Run the optional entry point on local Parquet without AWS or existing output writes."""
    import json
    import pandas as pd
    from colombia_impo.benchmark import group_compare as entry
    from colombia_impo.common import config, spark_session

    source, output = tmp_path / "input", tmp_path / "annual-analysis"
    annual_sample(spark).write.parquet(str(source))
    settings = config.Settings("unused", str(tmp_path / "curated"), "us-east-1")
    monkeypatch.setattr(config, "load_settings", lambda: settings)
    monkeypatch.setattr(spark_session, "build_spark", lambda *a, **k: spark)
    monkeypatch.setattr(spark, "stop", lambda: None)
    # Keep this fixture's two group columns; the production command uses all configured levels.
    from colombia_impo.common import params
    monkeypatch.setattr(params, "load_params", lambda _: {"group_levels": [["hs2"], ["transport_mode"]],
                                                         "min_group_records": 2})
    monkeypatch.setattr("sys.argv", ["annual-groups", "--input", str(source), "--output-dir", str(output),
                                     "--top-groups", "1", "--plot"])
    assert entry.main() == 0
    annual = pd.read_csv(output / "annual_group_burden.csv", dtype={"hs2": str})
    assert set(annual.fech_year) == {2012, 2013}
    assert "02" in set(annual.hs2.dropna())  # Leading zero survives the CSV contract.
    selection = pd.read_csv(output / "selected_groups.csv", dtype={"hs2": str})
    assert selection.loc[selection.level == "hs2", "hs2"].tolist() == ["02"]
    assert selection.loc[selection.level == "hs2", "observed_years"].tolist() == [2]
    assert json.loads((output / "run_summary.json").read_text())["eligible_records"] == 6
    assert len(list(output.glob("*.png"))) == 2
    assert not (tmp_path / "curated").exists()


@pytest.mark.parametrize("relative", ["benchmark", "benchmark/nested"])
def test_annual_cli_protects_existing_result_locations(monkeypatch, relative):
    from colombia_impo.benchmark import group_compare as entry
    from colombia_impo.common.config import PROJECT_ROOT

    monkeypatch.setattr("sys.argv", ["annual-groups", "--output-dir", str(PROJECT_ROOT / "results" / relative)])
    with pytest.raises(SystemExit) as error:
        entry.main()
    assert error.value.code == 2
