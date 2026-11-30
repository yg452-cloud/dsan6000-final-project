from unittest.mock import Mock

import pytest

from colombia_impo.common.config import Settings
from colombia_impo.incremental import demo


def test_a_preflight_rejects_staging_files_and_missing_month(monkeypatch):
    settings = Settings("s3://raw/", "s3://own/curated/", "us-east-1")
    keys = [f"curated/imports_spark/year={y}/month={m:02d}/part.parquet"
            for y in range(2012, 2025) for m in range(1, 13) if (y, m) != (2024, 12)]
    keys.append("curated/imports_spark/.spark-staging-x/year=2024/month=12/part.parquet")
    client = Mock()
    client.get_paginator.return_value.paginate.return_value = [{"Contents": [{"Key": k} for k in keys]}]
    monkeypatch.setattr(demo, "load_settings", lambda: settings)
    monkeypatch.setattr(demo.boto3, "client", lambda *a, **k: client)
    with pytest.raises(ValueError, match="2024, 12"):
        demo.check_inputs()


def test_failed_release_upload_does_not_switch_current_pointer(monkeypatch, tmp_path):
    monkeypatch.setattr(demo, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(demo, "load_settings", lambda: Settings("s3://raw/", "s3://own/curated/", "us-east-1"))
    for name in ["benchmark/" + f for f in demo.BENCHMARK_FILES] + list(demo.C_FILES):
        path = tmp_path / "results" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("records\n1\n")
    writes = []
    def upload(**kwargs):
        writes.append(kwargs["Key"])
        if len(writes) == 2:
            raise OSError("simulated upload interruption")
    client = Mock()
    client.put_object.side_effect = upload
    monkeypatch.setattr(demo.boto3, "client", lambda *a, **k: client)
    with pytest.raises(OSError, match="interruption"):
        demo.publish_results({}, {})
    assert not any(key.endswith("/current.json") for key in writes)
    assert not (tmp_path / "results/incremental/dashboard_release.json").exists()


def test_invalid_c_stage_never_starts_a_process(monkeypatch):
    run = Mock()
    monkeypatch.setattr(demo.subprocess, "run", run)
    with pytest.raises(KeyError):
        demo.run_c_stage("unknown", "spark://master:7077")
    run.assert_not_called()
