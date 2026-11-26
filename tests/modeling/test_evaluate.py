"""Tests for modeling.evaluate (owner C)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: C removes this when evaluate is written")


def test_error_metrics_on_known_residuals() -> None:
    """Residuals 1 and -3 -> log_mae 2.0 and log_rmse sqrt(5)."""
    ...
