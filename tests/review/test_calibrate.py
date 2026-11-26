"""Tests for review.calibrate (owner C)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: C removes this when calibrate is written")


def test_group_thresholds_drops_small_groups() -> None:
    """With min_records=3, a group of two rows is absent from the output."""
    ...


def test_thresholds_with_fallback_records_rule_version() -> None:
    """Every output row carries the rule_version passed in."""
    ...
