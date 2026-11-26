"""Tests for storage_benchmark (owner A)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: A removes this when storage_benchmark is written")


def test_time_query_returns_rows_and_positive_seconds() -> None:
    """On a tiny local DataFrame, time_query returns rows equal to the number of years and seconds > 0."""
    ...
