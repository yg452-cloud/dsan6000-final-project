"""Tests for review.score (owner C)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: C removes this when score is written")


def test_assign_thresholds_falls_back_to_coarser_level() -> None:
    """A record whose fine group has no threshold gets the hs2+transport_mode threshold."""
    ...


def test_review_list_keeps_only_records_above_threshold() -> None:
    """Residuals 0.5 and 2.0 with threshold 1.0 -> one record listed."""
    ...
