from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pytest
from colombia_impo.common.params import load_params

from colombia_impo.common import tables
from colombia_impo.common.config import PROJECT_ROOT, Settings
from colombia_impo.incremental import update_month as update
from colombia_impo.incremental.registry import RegistryEntry, read_registry
from colombia_impo.pipeline import ingest_spark


def test_find_new_months_skips_processed_files():
    manifest = pd.DataFrame([(2024, 11, "nov", "v2"), (2024, 10, "oct", "v1")],
                            columns=["year", "month", "s3_uri", "etag"])
    registry = pd.DataFrame([asdict(RegistryEntry(uri, "v1", 2024, month, "success", "1", "2", 4, 1, "r"))
                             for uri, month in [("oct", 10), ("nov", 11)]])
    assert update.find_new_months(manifest, registry) == [(2024, 11)]


def test_restored_source_version_is_processed_again(monkeypatch, tmp_path):
    """Version A, then B, then A again: the month's outputs come from B, so A is not skipped."""
    settings = Settings("s3://raw/", f"{tmp_path}/curated/", "us-east-1")
    source = ["s3://raw/Impo_2024/11_Noviembre/nov.csv", "version-a"]
    monkeypatch.setattr(update, "source_version", lambda *_: tuple(source))
    for etag in ("version-a", "version-b"):
        source[1] = etag
        update.finish_month(settings, update.begin_month(settings, 2024, 11))
    assert update.begin_month(settings, 2024, 11).message == "skipped"
    source[1] = "version-a"
    restored = update.begin_month(settings, 2024, 11)
    assert (restored.status, restored.etag, restored.message) == ("started", "version-a", "")


def test_source_version_uses_current_object(monkeypatch):
    seen = []

    def listing(settings):
        seen.append(settings.raw_uri)
        return [{"Key": "imports/Impo_2024/11_Noviembre/nov.csv", "Size": 10,
                 "LastModified": datetime.now(timezone.utc), "ETag": '"changed"'},
                {"Key": "imports/Impo_2024/11_Noviembre/nov.sav"}]

    monkeypatch.setattr(update.build_manifest, "list_objects", listing)
    settings = Settings("s3://raw/imports/", "s3://out/", "us-east-1")
    assert update.source_version(settings, 2024, 11) == ("s3://raw/imports/Impo_2024/11_Noviembre/nov.csv", "changed")
    assert seen == ["s3://raw/imports/Impo_2024/11_"]


@pytest.fixture
def settings_with_model(spark, tmp_path, monkeypatch):
    """Persist a small logistics pipeline with C's production feature specification."""
    from colombia_impo.modeling.dataset import add_model_columns
    from colombia_impo.modeling.train import build_pipeline
    from colombia_impo.review import score

    settings = Settings("", f"{tmp_path}/curated/", "us-east-1")
    rows = [(float(10+i), float(i%7+1), float(2+i%9), 1+i%12,
             "84", "023", "249", "1", "03") for i in range(36)]
    training = spark.createDataFrame(rows, "fob_usd double, net_weight_kg double, freight_usd double, "
                                     "fech_month int, hs2 string, origin_country string, "
                                     "dispatch_country string, transport_mode string, entry_code string")
    params = load_params("modeling")
    model = build_pipeline(params["categorical_features"], params["numeric_features"],
                           params["regression"]).fit(add_model_columns(training))
    model.write().save(tables.table_uri(settings, tables.MODEL_LOGISTICS))
    monkeypatch.setattr(score, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(score, "OUTPUT_DIR", tmp_path / "summaries")
    return settings


def write_threshold(spark, settings, value, version="v1"):
    row = ("84", "023", "1", "hs2+origin_country+transport_mode", 42, value, version)
    threshold = spark.createDataFrame([row], "hs2 string, origin_country string, transport_mode string, "
                                      "level string, records long, threshold double, rule_version string")
    threshold.write.mode("overwrite").parquet(tables.table_uri(settings, tables.REVIEW_THRESHOLDS))


def test_rerunning_a_month_does_not_duplicate_rows(spark, tmp_path, monkeypatch, settings_with_model):
    """Run A, B and C on local storage, including a version mismatch and a retry."""
    settings = settings_with_model
    header = "FECH;PAISGEN;PAISPRO;VIATRANS;NABAN;CODLUIN;LUIN;CUIDAEXP;PNK;VAFODO;FLETE"
    layout = ingest_spark.parse_layout(header)

    def raw(year, month):
        folder = tmp_path / f"Impo_{year}" / f"{month:02d}_Source"
        folder.mkdir(parents=True)
        path = folder / "imports.csv"
        path.write_text(f"{header}\n{year % 100:02d}{month:02d};23;249;1;8471300000;03;Port;City;10;25;2\n")
        return str(path)

    november = raw(2024, 11)
    version = [november, "etag-1"]
    monkeypatch.setattr(update, "source_version", lambda *_: tuple(version))
    monkeypatch.setattr(ingest_spark, "detect_layout", lambda *_: layout)
    assert update.clean_month(spark, settings, 2019, 1, source_uri=raw(2019, 1)) == 1
    write_threshold(spark, settings, -100., version="old")
    with pytest.raises(ValueError, match="rule_version"):
        update.process_month(spark, settings, 2024, 11)
    counts = spark.read.parquet(tables.table_uri(settings, tables.BENCHMARK_ANNUAL))
    assert {(r.fech_year, r.records) for r in counts.collect()} == {(2019, 1), (2024, 1)}
    for name in (tables.BENCHMARK_GROUPS, tables.BENCHMARK_MONTHLY, tables.BENCHMARK_FIXED_BASKET):
        assert spark.read.parquet(tables.table_uri(settings, name)).count() > 0
    failed = read_registry(settings).query("status == 'failed'").iloc[0]
    assert failed.input_rows == 1 and failed.output_rows == 0 and "rule_version" in failed.message

    write_threshold(spark, settings, -100.)
    success = update.process_month(spark, settings, 2024, 11)
    assert (success.status, success.input_rows, success.output_rows) == ("success", 1, 1)

    monkeypatch.syspath_prepend(str(PROJECT_ROOT / "app"))
    import data_access
    monkeypatch.setattr(data_access, "load_settings", lambda: settings)
    assert data_access.load_annual_trend().records.tolist() == [1, 1]
    assert data_access.load_group_burden("hs2").records.tolist() == [2]
    reviewed = data_access.load_review_list(2024, 11, "1")
    assert list(zip(reviewed.hs2, reviewed.origin_country)) == [("84", "023")]
    assert reviewed.excess.iloc[0] > 0
    assert reviewed.predicted_freight_usd.notna().all()
    assert pd.read_csv(tmp_path / "summaries/review_summary_2024-11.csv").listed.tolist() == [1]
    assert data_access.load_review_list(2024, 11, "7").empty
    assert data_access.load_review_list(2024, 10).empty

    skipped = update.process_month(None, settings, 2024, 11)
    assert skipped.message == "skipped" and len(read_registry(settings)) == 4
    update.process_month(spark, settings, 2024, 11, force=True)
    version[1] = "etag-2"
    update.process_month(spark, settings, 2024, 11)
    rows = spark.read.parquet(tables.table_uri(settings, tables.IMPORTS)).groupBy("year", "month").count()
    assert {tuple(r) for r in rows.collect()} == {(2019, 1, 1), (2024, 11, 1)}
    assert spark.read.parquet(tables.table_uri(settings, tables.REVIEW_LIST)).count() == 1
    assert len(read_registry(settings)) == 8


def write_imports(spark, settings):
    """One cleaned 2024 declaration in each of October (freight 6) and November (freight 8)."""
    rows = [(2024, month, 2024, month, 100., 2., freight, "84", "023", "249", "03", "1", "file",
             False, False, False) for month, freight in [(10, 6.), (11, 8.)]]
    schema = ("year int, month int, fech_year int, fech_month int, fob_usd double, net_weight_kg double, "
              "freight_usd double, hs2 string, origin_country string, dispatch_country string, entry_code string, "
              "transport_mode string, source_file string, flag_nonpositive_value boolean, "
              "flag_invalid_month boolean, flag_placeholder_freight boolean")
    spark.createDataFrame(rows, schema).write.partitionBy("year", "month").parquet(
        tables.table_uri(settings, tables.IMPORTS))


def test_scoring_replaces_only_selected_review_partition_even_when_empty(spark, settings_with_model):
    from colombia_impo.review.score import score_months

    settings = settings_with_model
    write_imports(spark, settings)
    write_threshold(spark, settings, -100.)
    assert score_months(spark, settings, [(2024, 10), (2024, 11)]) == 2
    write_threshold(spark, settings, 100.)
    assert update.score_month(spark, settings, 2024, 11) == 0
    remaining = spark.read.parquet(tables.table_uri(settings, tables.REVIEW_LIST)).select("month", "freight_usd")
    assert [tuple(r) for r in remaining.collect()] == [(10, 6.)]


def test_scoring_rejects_a_month_that_was_never_ingested(spark, settings_with_model):
    """December has no IMPORTS partition, so it must not get an empty, "scored" review partition."""
    from colombia_impo.review.score import score_months

    settings = settings_with_model
    write_imports(spark, settings)
    write_threshold(spark, settings, -100.)
    with pytest.raises(ValueError, match=r"\(2024, 12\)"):
        score_months(spark, settings, [(2024, 11), (2024, 12)])
    assert not (Path(tables.table_uri(settings, tables.REVIEW_LIST)) / "year=2024").exists()


def test_scored_month_without_listings_stays_in_review_summaries(spark, tmp_path, settings_with_model):
    """November is scored but lists nothing: both summaries keep it as a zero row, so the
    release check can tell it from a month that was never scored (here, every other month)."""
    import duckdb
    from colombia_impo.incremental import demo

    settings = settings_with_model
    write_imports(spark, settings)
    write_threshold(spark, settings, -100.)
    assert update.score_month(spark, settings, 2024, 10) == 1
    write_threshold(spark, settings, 100.)
    assert update.score_month(spark, settings, 2024, 11) == 0
    summary = pd.read_csv(tmp_path / "summaries/review_summary_2024-11.csv")
    assert summary[["year", "month", "listed"]].values.tolist() == [[2024, 11, 0]]
    with duckdb.connect() as db:
        published = demo.summarize_review_list(db, settings, 2024)
    assert published[["month", "listed"]].values.tolist() == [[10, 1], [11, 0]]
