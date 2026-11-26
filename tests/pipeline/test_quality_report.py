"""Tests for quality_report (owner A)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: A removes this when quality_report is written")


def test_flag_counts_by_month_counts_each_flag() -> None:
    """Three rows in one month, one with each flag -> rows=3 and each flag count=1."""
    ...


def test_flagged_records_respects_limit_and_names_reason() -> None:
    """With limit_per_flag=1 each flag returns one row whose `flag` column names the reason."""
    ...
