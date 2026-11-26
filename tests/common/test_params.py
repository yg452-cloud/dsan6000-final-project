"""Tests for loading configs/*.yaml."""

from pathlib import Path

import pytest

from colombia_impo.common.params import load_params


def test_load_params_reads_repo_config() -> None:
    params = load_params("benchmark")
    assert params["base_year"] == 2019
    assert ["hs2"] in params["group_levels"]


def test_load_params_is_read_only() -> None:
    params = load_params("review")
    with pytest.raises(TypeError):
        params["rule_version"] = "changed"  # type: ignore[index]


def test_load_params_rejects_missing_and_non_mapping_files(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        load_params("nope", config_dir=tmp_path)
    (tmp_path / "bad.yaml").write_text("- just\n- a list\n", encoding="utf-8")
    with pytest.raises(ValueError, match="mapping"):
        load_params("bad", config_dir=tmp_path)
