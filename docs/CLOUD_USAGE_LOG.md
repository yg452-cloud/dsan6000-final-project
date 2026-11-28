# Cloud Usage Log

**Purpose:** record each EC2 cluster session (configuration, run time, shutdown) as evidence for the Spark usage report and to make sure no machines are left running.

Owner A records one row per cluster session. Enter the actual UTC times, master and worker instance types, Spark application ID, and the observed worker shutdown status. Record completed task counts from `results/pipeline/executor_evidence.csv`.

| Date | Purpose | Master instance | Workers (count x type) | Start (UTC) | End (UTC) | Workers terminated? | Notes |
|---|---|---|---|---|---|---|---|
| 2026-11-27 | Part A full ingest, quality reporting, reconciliation and storage comparison | 1 × t3.large | 2 × t3.large | 18:46:21 | 19:24:43 | Yes, both verified | Spark 3.5.7 application `app-20261127184943-0000` completed 334 and 332 tasks on the two workers. Each worker retried one S3A credential initialization failure. The final reconciliation finished at 19:17:47 UTC. |
| 2026-11-28 | Rerun after the 2023-07 `hs2` fix: full ingest, quality reporting, reconciliation and Part B benchmarks | 1 × t3.large | 2 × t3.large | 17:28:30 | 19:17:04 | Yes, both verified | Spark 3.5.7 application `app-20261128180523-0000` (ingest, 10 min) completed 333 and 331 tasks on the two workers. Each worker retried one S3A credential initialization failure. Quality (1.2 min), reconciliation (4.1 min) and benchmarks (9.4 min) ran as `app-20261128183354-0001`, `app-20261128183514-0002` and `app-20261128185255-0003`. Start and end are the worker launch and termination times and include environment setup. |

The master screenshot is from the 2026-11-28 session and shows both workers and the four completed applications. The Executors screenshot is from the 2026-11-27 session. The executor counts above come from the completed event logs. [Spark master](../results/pipeline/spark_master.png) · [Executors](../results/pipeline/spark_executors.png)
