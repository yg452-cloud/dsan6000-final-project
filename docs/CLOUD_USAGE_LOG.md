# Cloud Usage Log

**Purpose:** record each EC2 cluster session (configuration, run time, shutdown) as evidence for the Spark usage report and to make sure no machines are left running.

Owner A records one row per cluster session. Enter the actual UTC times, master and worker instance types, Spark application ID, and the observed worker shutdown status. Record completed task counts from `results/pipeline/executor_evidence.csv`.

| Date | Purpose | Master instance | Workers (count x type) | Start (UTC) | End (UTC) | Workers terminated? | Notes |
|---|---|---|---|---|---|---|---|
