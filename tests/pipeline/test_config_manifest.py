"""Unit tests for pipeline settings and the manifest file filter (no AWS calls)."""

from pathlib import Path

import pytest

from colombia_impo.common.config import load_settings, split_s3_uri
from colombia_impo.pipeline.build_manifest import parse_key

ENV_KEYS = ("RAW_URI", "CURATED_URI", "AWS_REGION")


@pytest.fixture
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ENV_KEYS:
        monkeypatch.delenv(key, raising=False)


def write_env(tmp_path: Path, text: str) -> Path:
    path = tmp_path / ".env"
    path.write_text(text, encoding="utf-8")
    return path


def test_load_settings_reads_env_file_and_adds_trailing_slash(tmp_path: Path, clean_env: None) -> None:
    env = write_env(tmp_path, "# comment\nRAW_URI=s3://raw/x\nCURATED_URI='s3://mine/cur/'\nAWS_REGION=us-east-1\n")
    settings = load_settings(env)
    assert settings.raw_uri == "s3://raw/x/"
    assert settings.curated_uri == "s3://mine/cur/"
    assert settings.imports_glob == "s3://mine/cur/imports_spark/year=*/month=*/*.parquet"


def test_environment_variable_overrides_env_file(
    tmp_path: Path, clean_env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = write_env(tmp_path, "RAW_URI=s3://raw/\nCURATED_URI=s3://mine/\nAWS_REGION=us-east-1\n")
    monkeypatch.setenv("CURATED_URI", "s3://teammate/curated")
    assert load_settings(env).curated_uri == "s3://teammate/curated/"


def test_load_settings_rejects_missing_and_non_s3_values(tmp_path: Path, clean_env: None) -> None:
    with pytest.raises(ValueError, match="Missing"):
        load_settings(write_env(tmp_path, "RAW_URI=s3://raw/\n"))
    with pytest.raises(ValueError, match="s3://"):
        load_settings(write_env(tmp_path, "RAW_URI=/local/data\nCURATED_URI=s3://m/\nAWS_REGION=us-east-1\n"))


def test_split_s3_uri() -> None:
    assert split_s3_uri("s3://bucket/a/b/") == ("bucket", "a/b/")


@pytest.mark.parametrize(
    ("key", "expected"),
    [
        ("colombia-customs/Impo_2024/01_Enero/Enero.csv", (2024, 1)),
        ("colombia-customs/Impo_2012/12_Diciembre/Diciembre.csv", (2012, 12)),
        ("colombia-customs/Impo_2024/01_Enero/Enero.dta", None),
        ("colombia-customs/Impo_2012/01_Enero/Enero.txt", None),
        ("colombia-customs/Impo_2025/01_Enero/Enero.csv", None),
        ("colombia-customs/Expo_2024/01_Enero/Enero.csv", None),
        ("colombia-customs/Impo_2024/01_Enero/.ipynb_checkpoints/Enero-checkpoint.csv", None),
    ],
)
def test_parse_key_keeps_only_study_period_import_csvs(key: str, expected: tuple[int, int] | None) -> None:
    assert parse_key(key) == expected
