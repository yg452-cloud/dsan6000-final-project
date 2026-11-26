"""Tests for benchmark.fixed_basket (owner B)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: B removes this when fixed_basket is written")


def test_base_weights_sum_to_one() -> None:
    """Weights over the base year's groups sum to 1."""
    ...


def test_fixed_basket_ignores_mix_change() -> None:
    """Same group burdens in both years but a different mix -> fixed_basket_burden equal across years."""
    ...
