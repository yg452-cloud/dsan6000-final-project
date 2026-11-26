# Cloud Usage Log

**Purpose:** record each EC2 cluster session (configuration, run time, shutdown) as evidence for the Spark usage report and to make sure no machines are left running.

Owner: A. One row per cluster session. Record shutdowns so the report can show resources were cleaned up.

| Date | Purpose | Master instance | Workers (count x type) | Start (UTC) | End (UTC) | Workers terminated? | Notes |
|---|---|---|---|---|---|---|---|
