# Cloud Usage Log

**Purpose:** record each EC2 cluster session (configuration, run time, shutdown) as evidence for the Spark usage report and to make sure no machines are left running.

Owner A records one row per cluster session. Enter the actual UTC times, master and worker instance types, Spark application ID, and the observed worker shutdown status. Record completed task counts from `results/pipeline/executor_evidence.csv`.

| Date | Purpose | Master instance | Workers (count x type) | Start (UTC) | End (UTC) | Workers terminated? | Notes |
|---|---|---|---|---|---|---|---|
| 2026-11-27 | Part A full ingest, quality reporting, reconciliation and storage comparison | 1 × t3.large | 2 × t3.large | 18:46:21 | 19:24:43 | Yes, both verified | Spark 3.5.7 application `app-20261127184943-0000` completed 334 and 332 tasks on the two workers. Each worker retried one S3A credential initialization failure. The final reconciliation finished at 19:17:47 UTC. |

The live screenshots show the ingest application and worker activity. The executor counts above come from the completed event log. [Spark master](../results/pipeline/spark_master.png) · [Executors](../results/pipeline/spark_executors.png)
