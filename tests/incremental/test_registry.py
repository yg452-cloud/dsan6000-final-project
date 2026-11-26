"""Tests for incremental.registry (owner D)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: D removes this when registry is written")


def test_is_processed_uses_latest_entry() -> None:
    """Entries success then failed for the same file -> False; failed then success -> True."""
    ...


def test_append_entry_rejects_unknown_status() -> None:
    """status "done" raises ValueError."""
    ...
