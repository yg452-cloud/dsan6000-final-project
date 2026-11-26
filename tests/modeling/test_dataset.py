"""Tests for modeling.dataset (owner C)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: C removes this when dataset is written")


def test_add_model_columns_uses_log1p_freight() -> None:
    """freight_usd 0.0 -> label 0.0; freight_usd e-1 -> label 1.0."""
    ...


def test_split_by_year_has_no_overlap() -> None:
    """Rows from 2022, 2023, 2024 land in train, validation and holdout respectively."""
    ...
