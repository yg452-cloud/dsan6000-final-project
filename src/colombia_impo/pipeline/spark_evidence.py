"""Summarise a Spark event log into per-executor task counts (Spark usage report evidence).

Owner: A | Proposal: Spark cluster evidence (Week 7-8)
Reads: an event log written with --event-log-dir (e.g. /tmp/spark-events/app-...)
Writes: results/pipeline/executor_evidence.csv
Run: python -m colombia_impo.pipeline.spark_evidence --event-log <path>
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pandas as pd

from colombia_impo.common.config import PROJECT_ROOT

EVIDENCE_CSV = PROJECT_ROOT / "results" / "pipeline" / "executor_evidence.csv"
EXECUTOR_COLUMNS = ["executor_id", "host", "tasks", "failed_tasks", "task_seconds"]


def read_event_log(path: Path) -> list[dict]:
    """Parse the JSON-lines event log into a list of event dicts. Raise FileNotFoundError if absent."""
    events = []
    with path.open(encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            if not line.strip():
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError as error:
                raise ValueError(f"{path}:{line_number}: invalid Spark event JSON") from error
            if not isinstance(event, dict) or "Event" not in event:
                raise ValueError(f"{path}:{line_number}: expected a Spark event object")
            events.append(event)
    return events


def executor_summary(events: list[dict]) -> pd.DataFrame:
    """One row per executor: executor_id, host, tasks, failed_tasks, task_seconds.

    Use SparkListenerExecutorAdded for host and SparkListenerTaskEnd for task results.
    Two or more hosts with tasks > 0 is the evidence that work ran on several EC2 nodes.
    """
    executors = {}
    for event in events:
        event_type = event["Event"]
        if event_type == "SparkListenerExecutorAdded":
            executor_id = str(event["Executor ID"])
            host = event["Executor Info"]["Host"]
        elif event_type == "SparkListenerTaskEnd":
            task = event["Task Info"]
            executor_id = str(task["Executor ID"])
            host = task["Host"]
        else:
            continue

        row = executors.setdefault(executor_id, dict(host=host, tasks=0, failed_tasks=0, task_seconds=0.0))
        if event_type == "SparkListenerTaskEnd":
            row["tasks"] += 1
            row["failed_tasks"] += event["Task End Reason"]["Reason"] != "Success"
            row["task_seconds"] += max(0, task["Finish Time"] - task["Launch Time"]) / 1_000

    rows = [dict(executor_id=executor_id, **row) for executor_id, row in sorted(executors.items())]
    return pd.DataFrame(rows, columns=EXECUTOR_COLUMNS)


def job_group_bytes_read(events: list[dict], group_id: str) -> int:
    """Sum executor input bytes for all recorded task attempts in a Spark job group."""
    stages = {
        stage
        for event in events
        if event["Event"] == "SparkListenerJobStart"
        and (event.get("Properties") or {}).get("spark.jobGroup.id") == group_id
        for stage in event["Stage IDs"]
    }
    if not stages:
        raise ValueError(f"Spark event log has no stages for job group {group_id!r}")

    return sum(
        ((event.get("Task Metrics") or {}).get("Input Metrics") or {}).get("Bytes Read", 0)
        for event in events
        if event["Event"] == "SparkListenerTaskEnd" and event["Stage ID"] in stages
    )


def main() -> int:
    """Parse --event-log, write the CSV, print the table; return exit code."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--event-log", type=Path, required=True)
    args = parser.parse_args()

    summary = executor_summary(read_event_log(args.event_log))
    EVIDENCE_CSV.parent.mkdir(parents=True, exist_ok=True)
    summary.to_csv(EVIDENCE_CSV, index=False)
    print(summary.to_string(index=False))
    print(f"Executor evidence -> {EVIDENCE_CSV}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
