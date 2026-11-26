"""Tests for incremental.update_month (owner D)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: D removes this when update_month is written")


def test_find_new_months_skips_processed_files() -> None:
    """Manifest with 2024-10 (processed) and 2024-11 (not) -> [(2024, 11)]."""
    ...


def test_rerunning_a_month_does_not_duplicate_rows() -> None:
    """Run clean_month twice for the same month on a local path: row count unchanged."""
    ...
