"""Tests for ordered trends and the shared-sample benchmark entry point."""

import pytest

from colombia_impo.benchmark.build_benchmarks import build_all
from colombia_impo.benchmark.trends import annual_trend, monthly_trend
from colombia_impo.common.tables import (
    BENCHMARK_ANNUAL, BENCHMARK_FIXED_BASKET, BENCHMARK_GROUPS, BENCHMARK_MONTHLY,
)


SCHEMA = "fech_year int, fech_month int, freight_usd double, fob_usd double, net_weight_kg double"


def test_annual_trend_has_one_row_per_year(spark):
    data = spark.createDataFrame([(2024, 2, 90., 100., 5.), (2023, 1, 2., 10., 1.),
                                 (2024, 1, 1., 10., 1.)], SCHEMA)
    rows = annual_trend(data).collect()
    assert [row.fech_year for row in rows] == [2023, 2024]
    assert rows[1].overall_burden == pytest.approx(91 / 110)
    months = monthly_trend(data).collect()
    assert [(r.fech_year, r.fech_month) for r in months] == [(2023, 1), (2024, 1), (2024, 2)]


def test_build_all_filters_invalid_rows_and_returns_shared_tables(spark):
    schema = SCHEMA + ", hs2 string, origin_country string, transport_mode string, entry_code string"
    rows = [(2019, 1, 1., 10., 1., "84", "023", "1", "BUN"),
            (2024, 1, 2., 10., 1., "84", "023", "1", "BUN"),
            (2024, 13, 999., 10., 1., "84", "023", "1", "BUN"),
            (2025, 1, 999., 10., 1., "84", "023", "1", "BUN"),
            (2024, 1, 999., 10., 0., "84", "023", "1", "BUN")]
    tables = build_all(spark.createDataFrame(rows, schema))
    assert set(tables) == {BENCHMARK_MONTHLY, BENCHMARK_ANNUAL, BENCHMARK_GROUPS, BENCHMARK_FIXED_BASKET}
    assert sum(r.records for r in tables[BENCHMARK_ANNUAL].collect()) == 2
    assert tables[BENCHMARK_MONTHLY].count() == 2
    assert tables[BENCHMARK_GROUPS].count() == 4
    assert [r.fixed_basket_burden for r in tables[BENCHMARK_FIXED_BASKET].collect()] == pytest.approx([0.1, 0.2])


def test_main_writes_all_tables_and_csvs_without_aws(spark, tmp_path, monkeypatch):
    from colombia_impo.benchmark import build_benchmarks as entry
    from colombia_impo.common.config import Settings

    schema = SCHEMA + ", hs2 string, origin_country string, transport_mode string, entry_code string"
    data = spark.createDataFrame([
        (2019, 1, 1., 10., 1., "84", "023", "1", "BUN"),
        (2024, 1, 2., 10., 1., "84", "023", "1", "BUN"),
    ], schema)
    data.write.parquet(str(tmp_path / "shared_imports"))
    monkeypatch.setattr(entry, "load_settings", lambda: Settings("s3://raw/", "s3://local/", "us-east-1"))
    monkeypatch.setattr(entry, "build_spark", lambda *args: spark)
    monkeypatch.setattr(entry, "to_s3a", lambda uri: str(tmp_path / uri.removeprefix("s3://local/")))
    monkeypatch.setattr(entry, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr("sys.argv", ["build_benchmarks", "--input", "s3://local/shared_imports"])
    # The session fixture owns shutdown, even though production main owns it.
    monkeypatch.setattr(spark, "stop", lambda: None)
    assert entry.main() == 0
    for name in [BENCHMARK_MONTHLY, BENCHMARK_ANNUAL, BENCHMARK_GROUPS, BENCHMARK_FIXED_BASKET]:
        assert spark.read.parquet(str(tmp_path / name)).count() > 0
        assert (tmp_path / "results" / "benchmark" / f"{name.rsplit('/', 1)[-1]}.csv").is_file()
    assert len(list((tmp_path / BENCHMARK_GROUPS).glob("level=*"))) == 4
