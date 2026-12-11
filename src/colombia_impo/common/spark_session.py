"""SparkSession factory with S3 (s3a) access from the local AWS credential chain.

Credentials are resolved on the driver with boto3 (~/.aws/credentials locally, the
instance profile on EC2) and passed to executors through the Hadoop configuration.
"""

from __future__ import annotations

import re
from pathlib import Path

import boto3
import pyspark
from pyspark.sql import SparkSession

TEMPORARY_PROVIDER = "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider"
SIMPLE_PROVIDER = "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
JVM_OPTIONS = "-XX:ReservedCodeCacheSize=512m"


def bundled_hadoop_version() -> str:
    """Hadoop version shipped with this PySpark; hadoop-aws must match it exactly."""
    jars_dir = Path(pyspark.__file__).parent / "jars"
    for jar in jars_dir.glob("hadoop-client-api-*.jar"):
        match = re.search(r"hadoop-client-api-(\d+\.\d+\.\d+)\.jar", jar.name)
        if match:
            return match.group(1)
    raise RuntimeError(f"Cannot find hadoop-client-api jar in {jars_dir}")


def s3a_credential_conf(region: str) -> dict[str, str]:
    credentials = boto3.Session(region_name=region).get_credentials()
    if credentials is None:
        raise RuntimeError("No AWS credentials found; update ~/.aws/credentials")
    frozen = credentials.get_frozen_credentials()
    conf = {
        "spark.hadoop.fs.s3a.access.key": frozen.access_key,
        "spark.hadoop.fs.s3a.secret.key": frozen.secret_key,
        "spark.hadoop.fs.s3a.endpoint.region": region,
        "spark.hadoop.fs.s3a.aws.credentials.provider": SIMPLE_PROVIDER,
    }
    if frozen.token:
        conf["spark.hadoop.fs.s3a.session.token"] = frozen.token
        conf["spark.hadoop.fs.s3a.aws.credentials.provider"] = TEMPORARY_PROVIDER
    return conf


def build_spark(
    app_name: str, master: str, region: str, event_log_dir: str | None = None, driver_memory: str = "6g"
) -> SparkSession:
    """Start (or attach to) Spark. `master` is e.g. local[*] or spark://<private-ip>:7077.

    `event_log_dir` (e.g. file:///tmp/spark-events or an s3a:// prefix) keeps the
    event log so the run can be replayed in the Spark history server as evidence.
    `driver_memory` matters in local mode, where the driver also runs every task.
    """
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.jars.packages", f"org.apache.hadoop:hadoop-aws:{bundled_hadoop_version()}")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", driver_memory)
        # Invalid numbers must become null rather than fail; Spark 4 defaults ANSI on.
        .config("spark.sql.ansi.enabled", "false")
        # Java 8 JVMs otherwise fill the JIT code cache on this job and stop compiling.
        .config("spark.driver.extraJavaOptions", JVM_OPTIONS)
        .config("spark.executor.extraJavaOptions", JVM_OPTIONS)
        # Check every row's field count against the full header, not only selected columns.
        .config("spark.sql.csv.parser.columnPruning.enabled", "false")
    )
    if event_log_dir:
        builder = (
            builder.config("spark.eventLog.enabled", "true")
            .config("spark.eventLog.dir", event_log_dir)
            .config("spark.eventLog.compress", "false")
            .config("spark.eventLog.rolling.enabled", "false")
        )
    for key, value in s3a_credential_conf(region).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def to_s3a(uri: str) -> str:
    """Hadoop needs the s3a:// scheme; the rest of the project uses s3://."""
    return re.sub(r"^s3://", "s3a://", uri)
