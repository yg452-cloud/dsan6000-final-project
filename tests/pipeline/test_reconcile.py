"""Tests for reconcile (owner A)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: A removes this when reconcile is written")


def test_compare_totals_matches_identical_months() -> None:
    """Same rows and FOB on both sides -> is_match True for every month."""
    ...


def test_compare_totals_flags_missing_and_different_months() -> None:
    """A month only in raw, and a month with different rows, are both is_match False."""
    ...
