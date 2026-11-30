"""Single list of every shared table: its S3 location and key columns.

Owner: A (shared contract; change only after telling the whole team).
All tables live under CURATED_URI. Code must build paths with table_uri(), never by hand.
Human-readable version: docs/INTERFACES.md.
"""

from __future__ import annotations

from colombia_impo.common.config import Settings

# Written by A (pipeline)
IMPORTS = "imports_spark"                       # cleaned declarations, partitioned year=/month=
QUALITY_FLAGGED = "quality/flagged_records"     # records with at least one quality flag

# Written by B (benchmark)
BENCHMARK_MONTHLY = "benchmark/trend_monthly"
BENCHMARK_ANNUAL = "benchmark/trend_annual"
BENCHMARK_GROUPS = "benchmark/group_burden"     # partitioned by level=
BENCHMARK_FIXED_BASKET = "benchmark/fixed_basket"

# Written by C (modeling, review)
MODEL_BASELINE = "models/baseline"
MODEL_LOGISTICS = "models/logistics"
PREDICTIONS = "predictions"                     # partitioned by model=/year=
REVIEW_THRESHOLDS = "review/thresholds"
REVIEW_LIST = "review_list"                     # partitioned by year=/month=

# Written by D (incremental)
REGISTRY = "registry"

ALL_TABLES = (
    IMPORTS, QUALITY_FLAGGED, BENCHMARK_MONTHLY, BENCHMARK_ANNUAL, BENCHMARK_GROUPS,
    BENCHMARK_FIXED_BASKET, MODEL_BASELINE, MODEL_LOGISTICS, PREDICTIONS,
    REVIEW_THRESHOLDS, REVIEW_LIST, REGISTRY,
)

# Columns of IMPORTS (see docs/DATA_DICTIONARY.md)
QUALITY_FLAG_COLUMNS = ("flag_nonpositive_value", "flag_invalid_month", "flag_placeholder_freight")
IMPORT_COLUMNS = (
    "fech_year", "fech_month", "origin_country", "dispatch_country", "transport_mode",
    "entry_code", "entry_name", "exporter_city", "hs2", "net_weight_kg", "fob_usd",
    "freight_usd", "source_file", *QUALITY_FLAG_COLUMNS,
)
PARTITION_COLUMNS = ("year", "month")

# The query app uses transport_mode for filtering and the residual columns to explain selection.
REVIEW_COLUMNS = (
    "source_file", "year", "month", "hs2", "origin_country", "transport_mode", "freight_usd", "predicted_freight_usd",
    "residual", "threshold", "level", "group_records", *QUALITY_FLAG_COLUMNS, "rule_version",
)


def table_uri(settings: Settings, table: str) -> str:
    """S3 prefix of a shared table, e.g. table_uri(settings, REVIEW_LIST)."""
    return f"{settings.curated_uri}{table}/"
