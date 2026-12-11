"""Tests for spark_evidence (owner A)."""

import json
from pathlib import Path

import pytest

from colombia_impo.pipeline.spark_evidence import executor_summary, job_group_bytes_read, read_event_log


def executor_added(executor_id: str, host: str) -> dict:
    return {"Event": "SparkListenerExecutorAdded", "Executor ID": executor_id, "Executor Info": {"Host": host}}


def task_end(executor_id: str, host: str, *, reason: str = "Success", stage: int = 0, bytes_read: int = 0) -> dict:
    return {
        "Event": "SparkListenerTaskEnd",
        "Stage ID": stage,
        "Task Info": {"Executor ID": executor_id, "Host": host, "Launch Time": 1000, "Finish Time": 1234},
        "Task End Reason": {"Reason": reason},
        "Task Metrics": {"Input Metrics": {"Bytes Read": bytes_read}},
    }


def test_executor_summary_counts_tasks_per_host() -> None:
    events = [
        executor_added("1", "worker-a"), executor_added("2", "worker-b"), executor_added("3", "worker-c"),
        task_end("1", "worker-a"), task_end("2", "worker-b"), task_end("1", "worker-a"),
    ]
    summary = executor_summary(events)
    assert list(zip(summary["host"], summary["tasks"])) == [("worker-a", 2), ("worker-b", 1), ("worker-c", 0)]
    assert summary["task_seconds"].tolist() == pytest.approx([0.468, 0.234, 0.0])


def test_executor_summary_counts_failed_tasks() -> None:
    events = [task_end("1", "worker-a"), task_end("1", "worker-a", reason="ExceptionFailure")]
    summary = executor_summary(events)
    assert summary.loc[0, "tasks"] == 2
    assert summary.loc[0, "failed_tasks"] == 1


def test_job_group_bytes_only_counts_its_stages(tmp_path: Path) -> None:
    events = [
        {"Event": "SparkListenerJobStart", "Stage IDs": [1], "Properties": {"spark.jobGroup.id": "csv"}},
        {"Event": "SparkListenerJobStart", "Stage IDs": [1, 2], "Properties": {"spark.jobGroup.id": "csv"}},
        {"Event": "SparkListenerJobStart", "Stage IDs": [3], "Properties": {"spark.jobGroup.id": "parquet"}},
        task_end("1", "worker-a", stage=1, bytes_read=1000),
        task_end("1", "worker-a", stage=2, bytes_read=500),
        task_end("1", "worker-a", stage=3, bytes_read=200),
    ]
    log = tmp_path / "app-123"
    log.write_text("\n".join(map(json.dumps, events)), encoding="utf-8")
    parsed = read_event_log(log)
    assert job_group_bytes_read(parsed, "csv") == 1500
    assert job_group_bytes_read(parsed, "parquet") == 200
