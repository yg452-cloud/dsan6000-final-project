"""Tests for benchmark.group_compare (owner B)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: B removes this when group_compare is written")


def test_group_burden_marks_sparse_groups() -> None:
    """With min_records=2, a group with one record has is_sparse True."""
    ...


def test_all_group_tables_labels_levels() -> None:
    """Levels [["hs2"], ["hs2", "transport_mode"]] produce level values "hs2" and "hs2+transport_mode"."""
    ...
