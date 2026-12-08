from dataclasses import asdict, replace

import pytest

from colombia_impo.common.config import Settings
from colombia_impo.incremental.registry import RegistryEntry, append_entry, is_processed, read_registry


def test_is_processed_uses_latest_entry(tmp_path):
    settings = Settings("unused", f"{tmp_path}/", "us-east-1")
    initial = RegistryEntry("s3://raw/nov.csv", "v1", 2024, 11, "started",
                            "2024-12-01T10:00:00+00:00", "", 0, 0, "rule1")
    history = read_registry(settings)
    assert set(history.columns) == set(asdict(initial))
    assert not is_processed(history, 2024, 11, initial.source_uri, initial.etag)
    success = replace(initial, status="success", finished_at="2024-12-01T10:05:00+00:00",
                      input_rows=100, output_rows=4)
    retry = replace(initial, started_at="2024-12-02T10:00:00+00:00")
    failed = replace(retry, status="failed", finished_at="2024-12-02T10:01:00+00:00")
    for event, expected in ((initial, False), (success, True), (retry, False), (failed, False)):
        append_entry(settings, event)
        assert is_processed(read_registry(settings), 2024, 11, initial.source_uri, "v1") == expected
    final = replace(success, started_at="2024-12-03T10:00:00+00:00",
                    finished_at="2024-12-03T10:05:00+00:00")
    append_entry(settings, final)
    history = read_registry(settings).sort_values("started_at", ascending=False)
    assert len(history) == 5
    assert is_processed(history, 2024, 11, initial.source_uri, "v1")
    assert not is_processed(history, 2024, 11, initial.source_uri, "v2")
    assert not is_processed(history, 2024, 11, "s3://raw/other.csv", "v1")


def test_append_entry_rejects_unknown_status(tmp_path):
    settings = Settings("", f"{tmp_path}/", "")
    with pytest.raises(ValueError, match="status"):
        append_entry(settings, RegistryEntry("file", "v1", 2024, 11, "done", "", "", 0, 0, "v1"))
    assert read_registry(settings).empty
