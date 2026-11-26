"""Summarise a Spark event log into per-executor task counts (Spark usage report evidence).

Owner: A | Proposal: Spark cluster evidence (Week 7-8)
Reads: an event log written with --event-log-dir (e.g. /tmp/spark-events/app-...)
Writes: results/pipeline/executor_evidence.csv
Run: python -m colombia_impo.pipeline.spark_evidence --event-log <path>
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd


def read_event_log(path: Path) -> list[dict]:
    """Parse the JSON-lines event log into a list of event dicts. Raise FileNotFoundError if absent."""
    raise NotImplementedError("A: read_event_log")


def executor_summary(events: list[dict]) -> pd.DataFrame:
    """One row per executor: executor_id, host, tasks, failed_tasks, task_seconds.

    Use SparkListenerExecutorAdded for host and SparkListenerTaskEnd for task results.
    Two or more hosts with tasks > 0 is the evidence that work ran on several EC2 nodes.
    """
    raise NotImplementedError("A: executor_summary")


def main() -> int:
    """Parse --event-log, write the CSV, print the table; return exit code."""
    raise NotImplementedError("A: spark_evidence.main")


if __name__ == "__main__":
    raise SystemExit(main())
