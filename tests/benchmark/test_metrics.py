"""Tests for benchmark.metrics (owner B)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: B removes this when metrics is written")


def test_overall_burden_is_ratio_of_sums_not_mean_of_ratios() -> None:
    """Records (freight 1, fob 10) and (freight 90, fob 100): overall 91/110, median record burden 0.5."""
    ...


def test_add_coverage_shares_sum_to_one() -> None:
    """fob_share over all groups sums to 1 when total_fob_usd is the overall FOB."""
    ...
