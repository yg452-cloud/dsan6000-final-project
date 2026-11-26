"""Tests for modeling.features (owner C)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: C removes this when features is written")


def test_preprocessing_keeps_unseen_categories() -> None:
    """Fit on hs2 values {"01"}, transform hs2 "99": no error, features vector produced."""
    ...
