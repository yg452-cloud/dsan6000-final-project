"""Tests for spark_evidence (owner A)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: A removes this when spark_evidence is written")


def test_executor_summary_counts_tasks_per_host() -> None:
    """Two ExecutorAdded events on different hosts and three TaskEnd events -> two rows, tasks 2 and 1."""
    ...


def test_executor_summary_counts_failed_tasks() -> None:
    """A TaskEnd with a non-Success reason increments failed_tasks."""
    ...
