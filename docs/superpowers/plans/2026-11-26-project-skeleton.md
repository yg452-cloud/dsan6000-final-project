# Project Skeleton Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Turn the repository into an installable `colombia_impo` package with one stub file per remaining deliverable, so each team member fills in existing files.

**Architecture:** `src/colombia_impo/` holds the pipeline code grouped by proposal step (`common`, `pipeline`, `benchmark`, `modeling`, `review`, `incremental`). Parameters live in `configs/*.yaml`, shared table locations in `common/tables.py`. Root folders `dags/`, `app/`, `report/`, `docs/`, `results/` hold the Airflow DAG, Streamlit app, Quarto report, docs and small result tables. Stub functions have final signatures and docstrings and raise `NotImplementedError`; their tests are skipped.

**Tech Stack:** Python 3.11, PySpark 3.5.7, boto3, pandas, PyYAML, DuckDB (app reads), Streamlit, Airflow (DAG only, not installed locally), Quarto, pytest. Install with `uv pip install --python .venv/bin/python ...` (the venv has no pip).

Spec: `docs/superpowers/specs/2026-11-26-project-skeleton-design.md`

## Conventions used by every stub

- Module docstring first line: what the file does. Then `Owner:`, `Proposal step:`, `Reads:`, `Writes:` lines.
- Function bodies of stubs: the docstring, then `raise NotImplementedError("<owner>: <function name>")`.
- Stub test files start with `pytestmark = pytest.mark.skip(reason="stub: <owner> removes this when the module is written")`; each test has a docstring saying what to check and body `...`.
- All commands run from the repository root `/Users/guiyanmin/Desktop/GU/Course/DSAN-6000/colombia-impo`.

---

### Task 1: Make the repo a package and move the existing pipeline into it

**Files:**
- Create: `pyproject.toml`, `src/colombia_impo/__init__.py`, `src/colombia_impo/common/__init__.py`, `src/colombia_impo/pipeline/__init__.py`, `tests/__init__.py` is NOT created (pytest uses rootdir imports)
- Move: `pipeline/config.py` → `src/colombia_impo/common/config.py`; `pipeline/spark_session.py` → `src/colombia_impo/common/spark_session.py`; `pipeline/build_manifest.py`, `pipeline/ingest_spark.py` → `src/colombia_impo/pipeline/`; `pipeline/test_config_manifest.py` → `tests/pipeline/test_config_manifest.py`; `pipeline/test_ingest_spark.py` → `tests/pipeline/test_ingest_spark.py`; `pipeline/manifest/impo_manifest.csv` → `results/pipeline/impo_manifest.csv`; `pipeline/logs/ingest_spark_log.csv` → `results/pipeline/ingest_spark_log.csv`; `pipeline/README.md` → `docs/spark_pipeline.md`
- Modify: `requirements.txt`, `eda/plot_style.py:9-18`

- [ ] **Step 1: Move files with git**

```bash
mkdir -p src/colombia_impo/common src/colombia_impo/pipeline tests/pipeline results/pipeline
git mv pipeline/config.py src/colombia_impo/common/config.py
git mv pipeline/spark_session.py src/colombia_impo/common/spark_session.py
git mv pipeline/build_manifest.py src/colombia_impo/pipeline/build_manifest.py
git mv pipeline/ingest_spark.py src/colombia_impo/pipeline/ingest_spark.py
git mv pipeline/test_config_manifest.py tests/pipeline/test_config_manifest.py
git mv pipeline/test_ingest_spark.py tests/pipeline/test_ingest_spark.py
git mv pipeline/manifest/impo_manifest.csv results/pipeline/impo_manifest.csv
git mv pipeline/logs/ingest_spark_log.csv results/pipeline/ingest_spark_log.csv
git mv pipeline/README.md docs/spark_pipeline.md
rm -rf pipeline
touch src/colombia_impo/__init__.py src/colombia_impo/common/__init__.py src/colombia_impo/pipeline/__init__.py
```

- [ ] **Step 2: Create `pyproject.toml`**

```toml
[build-system]
requires = ["setuptools>=68"]
build-backend = "setuptools.build_meta"

[project]
name = "colombia-impo"
version = "0.1.0"
description = "Colombian import freight cost benchmarks, prediction and review (DSAN 6000)"
requires-python = ">=3.10"

[tool.setuptools.packages.find]
where = ["src"]

[tool.pytest.ini_options]
testpaths = ["tests"]
```

- [ ] **Step 3: Fix the project root in `src/colombia_impo/common/config.py`**

The file is now three levels below the repo root. Replace

```python
PROJECT_ROOT = Path(__file__).resolve().parent.parent
```

with

```python
PROJECT_ROOT = Path(__file__).resolve().parents[3]  # src/colombia_impo/common/config.py -> repo root
```

- [ ] **Step 4: Switch imports and output paths to the package**

In `src/colombia_impo/pipeline/build_manifest.py` replace

```python
from config import FIRST_YEAR, LAST_YEAR, PROJECT_ROOT, Settings, load_settings, split_s3_uri

MANIFEST_DIR = PROJECT_ROOT / "pipeline" / "manifest"
```

with

```python
from colombia_impo.common.config import FIRST_YEAR, LAST_YEAR, PROJECT_ROOT, Settings, load_settings, split_s3_uri

MANIFEST_DIR = PROJECT_ROOT / "results" / "pipeline"
```

and in its docstring replace `Usage: .venv/bin/python pipeline/build_manifest.py` with `Usage: .venv/bin/python -m colombia_impo.pipeline.build_manifest` and `Output: pipeline/manifest/impo_manifest.csv` with `Output: results/pipeline/impo_manifest.csv`.

In `src/colombia_impo/pipeline/ingest_spark.py` replace

```python
from build_manifest import MANIFEST_CSV
from config import PROJECT_ROOT, Settings, load_settings, split_s3_uri
from spark_session import build_spark, to_s3a
```

with

```python
from colombia_impo.common.config import PROJECT_ROOT, Settings, load_settings, split_s3_uri
from colombia_impo.common.spark_session import build_spark, to_s3a
from colombia_impo.pipeline.build_manifest import MANIFEST_CSV
```

and replace

```python
LOG_DIR = PROJECT_ROOT / "pipeline" / "logs"
```

with

```python
LOG_DIR = PROJECT_ROOT / "results" / "pipeline"
```

Then in the same file's docstring and messages replace every `pipeline/manifest/impo_manifest.csv` with `results/pipeline/impo_manifest.csv`, every `pipeline/logs/ingest_spark_log.csv` with `results/pipeline/ingest_spark_log.csv`, `run pipeline/build_manifest.py first` with `run python -m colombia_impo.pipeline.build_manifest first`, and each `.venv/bin/python pipeline/ingest_spark.py` with `.venv/bin/python -m colombia_impo.pipeline.ingest_spark`.

In `tests/pipeline/test_config_manifest.py` replace

```python
from build_manifest import parse_key
from config import load_settings, split_s3_uri
```

with

```python
from colombia_impo.common.config import load_settings, split_s3_uri
from colombia_impo.pipeline.build_manifest import parse_key
```

In `tests/pipeline/test_ingest_spark.py` replace

```python
from ingest_spark import SourceLayout, clean_num, core_columns, parse_layout, read_group
```

with

```python
from colombia_impo.pipeline.ingest_spark import SourceLayout, clean_num, core_columns, parse_layout, read_group
```

- [ ] **Step 5: Point the EDA at the package**

In `eda/plot_style.py` replace

```python
import sys
from pathlib import Path

import duckdb
import matplotlib

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "pipeline"))  # S3 settings are shared with the Spark pipeline

from config import Settings, load_settings  # noqa: E402
```

with

```python
from pathlib import Path

import duckdb
import matplotlib

from colombia_impo.common.config import Settings, load_settings

PROJECT_ROOT = Path(__file__).resolve().parent.parent
```

- [ ] **Step 6: Add dependencies and install the package**

Replace `requirements.txt` with:

```
boto3==1.44.12
duckdb==2.0.1
matplotlib==3.11.2
numpy==2.4.6
pandas==3.1.1
pyarrow==26.0.1
pyspark==3.5.7
pytest==9.2.0
pyyaml==6.0.2
streamlit==1.50.0
```

Run: `uv pip install --python .venv/bin/python -r requirements.txt && uv pip install --python .venv/bin/python -e .`
Expected: both commands finish without errors.

- [ ] **Step 7: Run the moved tests**

Run: `.venv/bin/python -m pytest -q -p no:cacheprovider`
Expected: `24 passed`

Run: `.venv/bin/python -m pytest -q -p no:cacheprovider eda`
Expected: `12 passed`

Run: `.venv/bin/python -m colombia_impo.pipeline.build_manifest`
Expected: `156 monthly CSVs, 9.9 GB -> results/pipeline/impo_manifest.csv` (needs valid AWS credentials; if they are expired, note it and continue).

- [ ] **Step 8: Commit**

```bash
git add -A pyproject.toml requirements.txt src tests results docs eda/plot_style.py
git commit -m "refactor: move Spark pipeline into colombia_impo package

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 2: Parameter files and loader

**Files:**
- Create: `configs/pipeline.yaml`, `configs/benchmark.yaml`, `configs/modeling.yaml`, `configs/review.yaml`, `src/colombia_impo/common/params.py`
- Test: `tests/common/test_params.py`

- [ ] **Step 1: Write the config files**

`configs/pipeline.yaml`:

```yaml
# Quality flag rules (owner A). Used by ingest_spark.py and quality_report.py.
placeholder_freight_max_usd: 0.04   # freight at or below this is flagged as a rounded/placeholder value
```

`configs/benchmark.yaml`:

```yaml
# Cost benchmark settings (owner B).
base_year: 2019                     # fixed-basket weights come from this year
fixed_basket_keys: [hs2, transport_mode]
group_levels:                       # one comparison table per level
  - [hs2]
  - [origin_country]
  - [transport_mode]
  - [entry_code]
min_group_records: 30               # groups with fewer records are flagged as sparse
```

`configs/modeling.yaml`:

```yaml
# Prediction settings (owner C).
train_years: [2022]
validation_years: [2023]
holdout_years: [2024]               # already viewed; do not tune on it
numeric_features: [log_fob, log_weight]
categorical_features: [hs2, origin_country, dispatch_country, transport_mode, entry_code, month_label]
regression:
  max_iter: 100
  reg_param: 0.0
  elastic_net_param: 0.0
```

`configs/review.yaml`:

```yaml
# Review scoring rules (owner C with B). Bump rule_version whenever a value changes.
rule_version: v1
calibration_years: [2023]
threshold_quantile: 0.99            # residual quantile within a comparable group
min_group_records: 30
group_fallback:                     # try each level in order until support is enough
  - [origin_country, entry_code, transport_mode]
  - [hs2, transport_mode]
  - [transport_mode]
```

- [ ] **Step 2: Write the failing test** `tests/common/test_params.py`

```python
"""Tests for loading configs/*.yaml."""

from pathlib import Path

import pytest

from colombia_impo.common.params import load_params


def test_load_params_reads_repo_config() -> None:
    params = load_params("benchmark")
    assert params["base_year"] == 2019
    assert ["hs2"] in params["group_levels"]


def test_load_params_is_read_only() -> None:
    params = load_params("review")
    with pytest.raises(TypeError):
        params["rule_version"] = "changed"  # type: ignore[index]


def test_load_params_rejects_missing_and_non_mapping_files(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        load_params("nope", config_dir=tmp_path)
    (tmp_path / "bad.yaml").write_text("- just\n- a list\n", encoding="utf-8")
    with pytest.raises(ValueError, match="mapping"):
        load_params("bad", config_dir=tmp_path)
```

- [ ] **Step 3: Run it to verify it fails**

Run: `.venv/bin/python -m pytest -q -p no:cacheprovider tests/common/test_params.py`
Expected: FAIL with `ModuleNotFoundError: No module named 'colombia_impo.common.params'`

- [ ] **Step 4: Implement** `src/colombia_impo/common/params.py`

```python
"""Load tunable parameters from configs/<name>.yaml as read-only mappings.

Owner: A (shared). Every stage reads its parameters here instead of hard-coding them.
"""

from __future__ import annotations

from pathlib import Path
from types import MappingProxyType
from typing import Any, Mapping

import yaml

from colombia_impo.common.config import PROJECT_ROOT

CONFIG_DIR = PROJECT_ROOT / "configs"


def load_params(name: str, config_dir: Path = CONFIG_DIR) -> Mapping[str, Any]:
    """Return configs/<name>.yaml as a read-only mapping (e.g. load_params("modeling"))."""
    path = config_dir / f"{name}.yaml"
    if not path.exists():
        raise FileNotFoundError(f"{path} not found")
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{path} must contain a mapping at the top level")
    return MappingProxyType(data)
```

- [ ] **Step 5: Run the test to verify it passes**

Run: `.venv/bin/python -m pytest -q -p no:cacheprovider tests/common/test_params.py`
Expected: `3 passed`

- [ ] **Step 6: Commit**

```bash
git add configs src/colombia_impo/common/params.py tests/common/test_params.py
git commit -m "feat: add YAML parameter files and loader

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 3: Shared table locations, eligible sample, Spark test fixture

**Files:**
- Create: `src/colombia_impo/common/tables.py`, `src/colombia_impo/common/sample.py`, `tests/conftest.py`
- Test: `tests/common/test_tables.py`, `tests/common/test_sample.py`

- [ ] **Step 1: Write the shared Spark fixture** `tests/conftest.py`

```python
"""Shared pytest fixtures."""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """Small local Spark session with the same parsing settings as the pipeline."""
    session = (
        SparkSession.builder.master("local[1]").appName("tests")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.csv.parser.columnPruning.enabled", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()
```

- [ ] **Step 2: Write the failing tests**

`tests/common/test_tables.py`:

```python
"""Tests for the shared table registry."""

from colombia_impo.common.config import Settings
from colombia_impo.common.tables import ALL_TABLES, IMPORTS, REVIEW_LIST, table_uri

SETTINGS = Settings(raw_uri="s3://raw/", curated_uri="s3://mine/cur/", aws_region="us-east-1")


def test_table_uri_joins_curated_prefix() -> None:
    assert table_uri(SETTINGS, REVIEW_LIST) == "s3://mine/cur/review_list/"


def test_imports_matches_settings_imports_uri() -> None:
    assert table_uri(SETTINGS, IMPORTS) == SETTINGS.imports_uri


def test_table_names_are_unique() -> None:
    assert len(ALL_TABLES) == len(set(ALL_TABLES))
```

`tests/common/test_sample.py`:

```python
"""Tests for the shared eligible-sample filter."""

from pyspark.sql import SparkSession

from colombia_impo.common.sample import eligible

COLUMNS = "fech_year int, fech_month int, net_weight_kg double, fob_usd double, freight_usd double"


def test_eligible_keeps_only_valid_positive_study_rows(spark: SparkSession) -> None:
    rows = [
        (2024, 1, 10.0, 100.0, 5.0),   # kept
        (2024, 13, 10.0, 100.0, 5.0),  # invalid month
        (2025, 1, 10.0, 100.0, 5.0),   # outside study years
        (2024, 1, 0.0, 100.0, 5.0),    # zero weight
        (2024, 1, 10.0, None, 5.0),    # missing FOB
        (2024, 1, 10.0, 100.0, -1.0),  # negative freight
    ]
    result = eligible(spark.createDataFrame(rows, COLUMNS)).collect()
    assert [(r.fech_year, r.fech_month) for r in result] == [(2024, 1)]
```

- [ ] **Step 3: Run them to verify they fail**

Run: `.venv/bin/python -m pytest -q -p no:cacheprovider tests/common`
Expected: FAIL with `ModuleNotFoundError` for `colombia_impo.common.tables` and `colombia_impo.common.sample`

- [ ] **Step 4: Implement** `src/colombia_impo/common/tables.py`

```python
"""Single list of every shared table: its S3 location and key columns.

Owner: A (shared contract; change only after telling the whole team).
All tables live under CURATED_URI. Code must build paths with table_uri(), never by hand.
Human-readable version: docs/interfaces.md.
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

# Columns of IMPORTS (see docs/data_dictionary.md)
IMPORT_COLUMNS = (
    "fech_year", "fech_month", "origin_country", "dispatch_country", "transport_mode",
    "entry_code", "entry_name", "exporter_city", "hs2", "net_weight_kg", "fob_usd",
    "freight_usd", "source_file",
)
PARTITION_COLUMNS = ("year", "month")
QUALITY_FLAG_COLUMNS = ("flag_nonpositive_value", "flag_invalid_month", "flag_placeholder_freight")


def table_uri(settings: Settings, table: str) -> str:
    """S3 prefix of a shared table, e.g. table_uri(settings, REVIEW_LIST)."""
    return f"{settings.curated_uri}{table}/"
```

- [ ] **Step 5: Implement** `src/colombia_impo/common/sample.py`

```python
"""Single definition of the eligible analysis sample, shared by benchmark and modeling.

Owner: A. Change it only with B and C, since it moves every metric and model.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from colombia_impo.common.config import FIRST_YEAR, LAST_YEAR


def eligible(df: DataFrame, first_year: int = FIRST_YEAR, last_year: int = LAST_YEAR) -> DataFrame:
    """Rows with a valid declaration month in the study years and positive weight, FOB and freight.

    Uses the declaration date (fech_year, fech_month), not the source folder partition.
    """
    return df.where(
        F.col("fech_year").between(first_year, last_year)
        & F.col("fech_month").between(1, 12)
        & (F.col("net_weight_kg") > 0)
        & (F.col("fob_usd") > 0)
        & (F.col("freight_usd") > 0)
    )
```

- [ ] **Step 6: Run the tests to verify they pass**

Run: `.venv/bin/python -m pytest -q -p no:cacheprovider tests/common`
Expected: `7 passed` (3 params + 3 tables + 1 sample)

- [ ] **Step 7: Commit**

```bash
git add tests/conftest.py tests/common src/colombia_impo/common/tables.py src/colombia_impo/common/sample.py
git commit -m "feat: add shared table registry and eligible-sample filter

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 4: Pipeline stubs (owner A)

**Files:**
- Create: `src/colombia_impo/pipeline/quality_report.py`, `reconcile.py`, `spark_evidence.py`, `storage_benchmark.py`
- Test: `tests/pipeline/test_quality_report.py`, `test_reconcile.py`, `test_spark_evidence.py`, `test_storage_benchmark.py`

- [ ] **Step 1: Write** `src/colombia_impo/pipeline/quality_report.py`

```python
"""Per-month quality flag counts and a list of flagged records.

Owner: A | Proposal step: 2 (format and quality flags)
Reads: IMPORTS (needs the flag_* columns added to ingest_spark.py first)
Writes: results/pipeline/quality_by_month.csv, QUALITY_FLAGGED on S3
Run: python -m colombia_impo.pipeline.quality_report [--master spark://<ip>:7077]
"""

from __future__ import annotations

from pyspark.sql import DataFrame


def flag_counts_by_month(df: DataFrame) -> DataFrame:
    """Return one row per (year, month): rows, then one count column per QUALITY_FLAG_COLUMNS entry.

    Example output columns: year, month, rows, flag_nonpositive_value, flag_invalid_month,
    flag_placeholder_freight.
    """
    raise NotImplementedError("A: flag_counts_by_month")


def flagged_records(df: DataFrame, limit_per_flag: int = 1000) -> DataFrame:
    """Return up to `limit_per_flag` records per flag, with a `flag` column naming the reason.

    Keep source_file so each record can be traced back to its CSV.
    """
    raise NotImplementedError("A: flagged_records")


def main() -> int:
    """Read IMPORTS, write the monthly CSV locally and the flagged records to S3; return exit code."""
    raise NotImplementedError("A: quality_report.main")


if __name__ == "__main__":
    raise SystemExit(main())
```

- [ ] **Step 2: Write** `src/colombia_impo/pipeline/reconcile.py`

```python
"""Check that raw CSVs and the cleaned Parquet agree month by month.

Owner: A | Proposal step: 3 (acceptance: rows, months and FOB totals match)
Reads: results/pipeline/impo_manifest.csv, raw CSVs on RAW_URI, IMPORTS
Writes: results/pipeline/reconciliation.csv
Run: python -m colombia_impo.pipeline.reconcile
"""

from __future__ import annotations

import pandas as pd
from pyspark.sql import SparkSession

FOB_RELATIVE_TOLERANCE = 1e-9


def raw_month_totals(spark: SparkSession, manifest: pd.DataFrame) -> pd.DataFrame:
    """Per manifest month: raw data rows (header excluded) and FOB total parsed with the same rule
    as ingest_spark.clean_num. Columns: year, month, raw_rows, raw_fob_usd.
    """
    raise NotImplementedError("A: raw_month_totals")


def parquet_month_totals(spark: SparkSession, imports_uri: str) -> pd.DataFrame:
    """Per partition of the cleaned Parquet. Columns: year, month, parquet_rows, parquet_fob_usd."""
    raise NotImplementedError("A: parquet_month_totals")


def compare_totals(raw: pd.DataFrame, parquet: pd.DataFrame,
                   fob_tolerance: float = FOB_RELATIVE_TOLERANCE) -> pd.DataFrame:
    """Join on (year, month) and return all months with columns rows_diff, fob_rel_diff, is_match.

    A month missing on either side is a mismatch. Rows dropped as malformed must be explained in
    the report, not hidden.
    """
    raise NotImplementedError("A: compare_totals")


def main() -> int:
    """Write results/pipeline/reconciliation.csv; return 0 if every month matches, else 2."""
    raise NotImplementedError("A: reconcile.main")


if __name__ == "__main__":
    raise SystemExit(main())
```

- [ ] **Step 3: Write** `src/colombia_impo/pipeline/spark_evidence.py`

```python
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
```

- [ ] **Step 4: Write** `src/colombia_impo/pipeline/storage_benchmark.py`

```python
"""Time the same aggregation on raw CSV and on the cleaned Parquet.

Owner: A | Proposal: engineering comparison (Week 4 Parquet)
Reads: raw CSVs for a few months, IMPORTS for the same months
Writes: results/pipeline/storage_benchmark.csv
Run: python -m colombia_impo.pipeline.storage_benchmark --months 2024-01 2024-02 2024-03
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession


@dataclass(frozen=True)
class BenchmarkResult:
    storage: str          # "csv" or "parquet"
    months: int
    seconds: float
    rows: int


def csv_source(spark: SparkSession, months: list[str]) -> DataFrame:
    """Cleaned-column DataFrame read straight from the raw CSVs (reuse ingest_spark.read_group)."""
    raise NotImplementedError("A: csv_source")


def parquet_source(spark: SparkSession, imports_uri: str, months: list[str]) -> DataFrame:
    """The same months read from IMPORTS with partition filters."""
    raise NotImplementedError("A: parquet_source")


def time_query(source: DataFrame, storage: str, months: int) -> BenchmarkResult:
    """Run annual freight burden (sum freight / sum FOB by year) and time it end to end."""
    raise NotImplementedError("A: time_query")


def main() -> int:
    """Run both sources, write the CSV; return exit code."""
    raise NotImplementedError("A: storage_benchmark.main")


if __name__ == "__main__":
    raise SystemExit(main())
```

- [ ] **Step 5: Write the skipped tests**

`tests/pipeline/test_quality_report.py`:

```python
"""Tests for quality_report (owner A)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: A removes this when quality_report is written")


def test_flag_counts_by_month_counts_each_flag() -> None:
    """Three rows in one month, one with each flag -> rows=3 and each flag count=1."""
    ...


def test_flagged_records_respects_limit_and_names_reason() -> None:
    """With limit_per_flag=1 each flag returns one row whose `flag` column names the reason."""
    ...
```

`tests/pipeline/test_reconcile.py`:

```python
"""Tests for reconcile (owner A)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: A removes this when reconcile is written")


def test_compare_totals_matches_identical_months() -> None:
    """Same rows and FOB on both sides -> is_match True for every month."""
    ...


def test_compare_totals_flags_missing_and_different_months() -> None:
    """A month only in raw, and a month with different rows, are both is_match False."""
    ...
```

`tests/pipeline/test_spark_evidence.py`:

```python
"""Tests for spark_evidence (owner A)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: A removes this when spark_evidence is written")


def test_executor_summary_counts_tasks_per_host() -> None:
    """Two ExecutorAdded events on different hosts and three TaskEnd events -> two rows, tasks 2 and 1."""
    ...


def test_executor_summary_counts_failed_tasks() -> None:
    """A TaskEnd with a non-Success reason increments failed_tasks."""
    ...
```

`tests/pipeline/test_storage_benchmark.py`:

```python
"""Tests for storage_benchmark (owner A)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: A removes this when storage_benchmark is written")


def test_time_query_returns_rows_and_positive_seconds() -> None:
    """On a tiny local DataFrame, time_query returns rows equal to the number of years and seconds > 0."""
    ...
```

- [ ] **Step 6: Run the test suite**

Run: `.venv/bin/python -m pytest -q -p no:cacheprovider tests`
Expected: `31 passed, 7 skipped`

- [ ] **Step 7: Commit**

```bash
git add src/colombia_impo/pipeline tests/pipeline
git commit -m "feat: add pipeline stubs for quality, reconciliation and Spark evidence

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 5: Benchmark stubs (owner B)

**Files:**
- Create: `src/colombia_impo/benchmark/__init__.py`, `metrics.py`, `trends.py`, `group_compare.py`, `fixed_basket.py`, `build_benchmarks.py`
- Test: `tests/benchmark/test_metrics.py`, `test_trends.py`, `test_group_compare.py`, `test_fixed_basket.py`

- [ ] **Step 1: Write** `src/colombia_impo/benchmark/metrics.py`

```python
"""Freight burden metrics used by every benchmark table.

Owner: B | Proposal step: 4 (research question 1)
Definitions (state the one used in every chart):
  overall_burden       = sum(freight_usd) / sum(fob_usd)
  freight_per_kg       = sum(freight_usd) / sum(net_weight_kg)
  median_record_burden = median of freight_usd / fob_usd per record
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame


def burden_metrics(df: DataFrame, group_cols: Sequence[str]) -> DataFrame:
    """Aggregate eligible records by `group_cols`.

    Output columns: *group_cols, records, fob_usd, freight_usd, net_weight_kg,
    overall_burden, freight_per_kg, median_record_burden.
    An empty `group_cols` returns one overall row.
    """
    raise NotImplementedError("B: burden_metrics")


def add_coverage(metrics: DataFrame, total_fob_usd: float) -> DataFrame:
    """Add fob_share = fob_usd / total_fob_usd so readers see how much value each group covers."""
    raise NotImplementedError("B: add_coverage")
```

- [ ] **Step 2: Write** `src/colombia_impo/benchmark/trends.py`

```python
"""Monthly and annual freight burden trends.

Owner: B | Proposal step: 4, layer 1 (trends)
Reads: eligible IMPORTS rows
"""

from __future__ import annotations

from pyspark.sql import DataFrame


def monthly_trend(df: DataFrame) -> DataFrame:
    """burden_metrics by (fech_year, fech_month), ordered by time."""
    raise NotImplementedError("B: monthly_trend")


def annual_trend(df: DataFrame) -> DataFrame:
    """burden_metrics by fech_year; should reproduce the proposal's 2019-2024 overall burdens."""
    raise NotImplementedError("B: annual_trend")
```

- [ ] **Step 3: Write** `src/colombia_impo/benchmark/group_compare.py`

```python
"""Freight burden by product, country, transport mode and entry point, with support.

Owner: B | Proposal step: 4, layer 2 (group comparisons)
Levels and the sparse threshold come from configs/benchmark.yaml.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame


def group_burden(df: DataFrame, level: Sequence[str], min_records: int) -> DataFrame:
    """burden_metrics by `level` plus fob_share and is_sparse (records < min_records)."""
    raise NotImplementedError("B: group_burden")


def all_group_tables(df: DataFrame, levels: Sequence[Sequence[str]], min_records: int) -> DataFrame:
    """Union of group_burden for every level, with a `level` column such as "hs2" or "hs2+transport_mode"."""
    raise NotImplementedError("B: all_group_tables")
```

- [ ] **Step 4: Write** `src/colombia_impo/benchmark/fixed_basket.py`

```python
"""Fixed-composition burden: separates "import mix changed" from "same goods cost more".

Owner: B | Proposal step: 4, layer 3 (fixed basket)
Method: weights = each (HS2 x mode) group's share of base-year FOB; each year's fixed-basket
burden = sum over groups present in that year and the base year of weight x group burden.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame


def base_weights(df: DataFrame, base_year: int, keys: Sequence[str]) -> DataFrame:
    """Columns: *keys, weight (sums to 1 over the base year's groups)."""
    raise NotImplementedError("B: base_weights")


def fixed_basket_burden(df: DataFrame, weights: DataFrame, keys: Sequence[str]) -> DataFrame:
    """One row per year: fech_year, fixed_basket_burden, actual_burden, covered_weight.

    covered_weight is the share of base weights whose group also appears in that year.
    """
    raise NotImplementedError("B: fixed_basket_burden")
```

- [ ] **Step 5: Write** `src/colombia_impo/benchmark/build_benchmarks.py`

```python
"""Entry script: build every benchmark table from the cleaned imports.

Owner: B | Proposal step: 4
Reads: IMPORTS, configs/benchmark.yaml
Writes: BENCHMARK_MONTHLY, BENCHMARK_ANNUAL, BENCHMARK_GROUPS, BENCHMARK_FIXED_BASKET on S3,
        and small CSV copies in results/benchmark/
Run: python -m colombia_impo.benchmark.build_benchmarks [--master spark://<ip>:7077]
"""

from __future__ import annotations

from pyspark.sql import DataFrame


def build_all(imports: DataFrame) -> dict[str, DataFrame]:
    """Apply common.sample.eligible, then return {table name from common.tables: DataFrame}."""
    raise NotImplementedError("B: build_all")


def main() -> int:
    """Start Spark, read IMPORTS, build_all, write each table to S3 and results/benchmark/."""
    raise NotImplementedError("B: build_benchmarks.main")


if __name__ == "__main__":
    raise SystemExit(main())
```

Also create an empty `src/colombia_impo/benchmark/__init__.py`.

- [ ] **Step 6: Write the skipped tests**

`tests/benchmark/test_metrics.py`:

```python
"""Tests for benchmark.metrics (owner B)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: B removes this when metrics is written")


def test_overall_burden_is_ratio_of_sums_not_mean_of_ratios() -> None:
    """Records (freight 1, fob 10) and (freight 90, fob 100): overall 91/110, median record burden 0.5."""
    ...


def test_add_coverage_shares_sum_to_one() -> None:
    """fob_share over all groups sums to 1 when total_fob_usd is the overall FOB."""
    ...
```

`tests/benchmark/test_trends.py`:

```python
"""Tests for benchmark.trends (owner B)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: B removes this when trends is written")


def test_annual_trend_has_one_row_per_year() -> None:
    """Records in 2023 and 2024 -> two rows ordered by fech_year."""
    ...
```

`tests/benchmark/test_group_compare.py`:

```python
"""Tests for benchmark.group_compare (owner B)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: B removes this when group_compare is written")


def test_group_burden_marks_sparse_groups() -> None:
    """With min_records=2, a group with one record has is_sparse True."""
    ...


def test_all_group_tables_labels_levels() -> None:
    """Levels [["hs2"], ["hs2", "transport_mode"]] produce level values "hs2" and "hs2+transport_mode"."""
    ...
```

`tests/benchmark/test_fixed_basket.py`:

```python
"""Tests for benchmark.fixed_basket (owner B)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: B removes this when fixed_basket is written")


def test_base_weights_sum_to_one() -> None:
    """Weights over the base year's groups sum to 1."""
    ...


def test_fixed_basket_ignores_mix_change() -> None:
    """Same group burdens in both years but a different mix -> fixed_basket_burden equal across years."""
    ...
```

- [ ] **Step 7: Run the test suite**

Run: `.venv/bin/python -m pytest -q -p no:cacheprovider tests`
Expected: `31 passed, 14 skipped`

- [ ] **Step 8: Commit**

```bash
git add src/colombia_impo/benchmark tests/benchmark
git commit -m "feat: add cost benchmark stubs

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 6: Modeling stubs (owner C)

**Files:**
- Create: `src/colombia_impo/modeling/__init__.py`, `dataset.py`, `features.py`, `train.py`, `evaluate.py`
- Test: `tests/modeling/test_dataset.py`, `test_features.py`, `test_evaluate.py`

- [ ] **Step 1: Write** `src/colombia_impo/modeling/dataset.py`

```python
"""Model inputs and the year-based train / validation / holdout split.

Owner: C | Proposal step: 5
Target: label = log1p(freight_usd). Never use CIF or any field derived from freight as input.
Years come from configs/modeling.yaml; 2024 is a fixed, already-viewed holdout: do not tune on it.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from pyspark.sql import DataFrame


@dataclass(frozen=True)
class Split:
    train: DataFrame
    validation: DataFrame
    holdout: DataFrame


def add_model_columns(df: DataFrame) -> DataFrame:
    """Add label (log1p freight), log_fob, log_weight and month_label (fech_month as a string)."""
    raise NotImplementedError("C: add_model_columns")


def split_by_year(df: DataFrame, params: Mapping[str, Any]) -> Split:
    """Split eligible rows by fech_year using train_years / validation_years / holdout_years."""
    raise NotImplementedError("C: split_by_year")
```

- [ ] **Step 2: Write** `src/colombia_impo/modeling/features.py`

```python
"""Spark ML preprocessing: StringIndexer -> OneHotEncoder -> VectorAssembler.

Owner: C | Proposal step: 5
Fit only on training data; unseen categories at scoring time go to the "keep" bucket.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.ml.base import Estimator, Transformer


def preprocessing_stages(categorical: Sequence[str], numeric: Sequence[str]) -> list[Estimator | Transformer]:
    """Stages producing a `features` vector from the given columns.

    StringIndexer(handleInvalid="keep") per categorical column, one OneHotEncoder over the
    indexed columns, then VectorAssembler over the encoded and numeric columns.
    An empty `categorical` gives the scale-baseline preprocessing.
    """
    raise NotImplementedError("C: preprocessing_stages")
```

- [ ] **Step 3: Write** `src/colombia_impo/modeling/train.py`

```python
"""Train the scale baseline and the logistics model, then save both pipelines.

Owner: C | Proposal step: 5
Reads: IMPORTS, configs/modeling.yaml
Writes: MODEL_BASELINE and MODEL_LOGISTICS on S3 (full PipelineModels, preprocessing included)
Run: python -m colombia_impo.modeling.train [--master spark://<ip>:7077]
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from pyspark.ml import Pipeline, PipelineModel
from pyspark.sql import DataFrame

MODEL_NAMES = ("baseline", "logistics")


def build_pipeline(categorical: Sequence[str], numeric: Sequence[str],
                   regression: Mapping[str, Any]) -> Pipeline:
    """preprocessing_stages + LinearRegression(labelCol="label") with the given regression params."""
    raise NotImplementedError("C: build_pipeline")


def train_models(train: DataFrame, params: Mapping[str, Any]) -> dict[str, PipelineModel]:
    """Fit "baseline" (numeric features only) and "logistics" (numeric + categorical)."""
    raise NotImplementedError("C: train_models")


def main() -> int:
    """Load data and params, train both models, save them with overwrite; return exit code."""
    raise NotImplementedError("C: train.main")


if __name__ == "__main__":
    raise SystemExit(main())
```

- [ ] **Step 4: Write** `src/colombia_impo/modeling/evaluate.py`

```python
"""Out-of-time evaluation: overall, monthly and group errors for both models.

Owner: C | Proposal step: 6
Reads: saved models, validation and holdout years
Writes: PREDICTIONS on S3; results/modeling/errors_<group>.csv
Run: python -m colombia_impo.modeling.evaluate --split validation|holdout
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame


def predict(model: PipelineModel, df: DataFrame, model_name: str) -> DataFrame:
    """Return df with prediction (log scale), residual = label - prediction, and model = model_name."""
    raise NotImplementedError("C: predict")


def error_metrics(predictions: DataFrame, group_cols: Sequence[str] = ()) -> DataFrame:
    """Columns: model, *group_cols, records, log_mae, log_rmse."""
    raise NotImplementedError("C: error_metrics")


def main() -> int:
    """Score the chosen split with both models, write predictions and error tables; return exit code.

    Group tables: overall, fech_month, transport_mode, hs2, size decile of fob_usd, sparse channel.
    """
    raise NotImplementedError("C: evaluate.main")


if __name__ == "__main__":
    raise SystemExit(main())
```

Also create an empty `src/colombia_impo/modeling/__init__.py`.

- [ ] **Step 5: Write the skipped tests**

`tests/modeling/test_dataset.py`:

```python
"""Tests for modeling.dataset (owner C)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: C removes this when dataset is written")


def test_add_model_columns_uses_log1p_freight() -> None:
    """freight_usd 0.0 -> label 0.0; freight_usd e-1 -> label 1.0."""
    ...


def test_split_by_year_has_no_overlap() -> None:
    """Rows from 2022, 2023, 2024 land in train, validation and holdout respectively."""
    ...
```

`tests/modeling/test_features.py`:

```python
"""Tests for modeling.features (owner C)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: C removes this when features is written")


def test_preprocessing_keeps_unseen_categories() -> None:
    """Fit on hs2 values {"01"}, transform hs2 "99": no error, features vector produced."""
    ...
```

`tests/modeling/test_evaluate.py`:

```python
"""Tests for modeling.evaluate (owner C)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: C removes this when evaluate is written")


def test_error_metrics_on_known_residuals() -> None:
    """Residuals 1 and -3 -> log_mae 2.0 and log_rmse sqrt(5)."""
    ...
```

- [ ] **Step 6: Run the test suite**

Run: `.venv/bin/python -m pytest -q -p no:cacheprovider tests`
Expected: `31 passed, 18 skipped`

- [ ] **Step 7: Commit**

```bash
git add src/colombia_impo/modeling tests/modeling
git commit -m "feat: add modeling stubs

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 7: Review stubs (owner C with B)

**Files:**
- Create: `src/colombia_impo/review/__init__.py`, `calibrate.py`, `score.py`
- Test: `tests/review/test_calibrate.py`, `test_score.py`

- [ ] **Step 1: Write** `src/colombia_impo/review/calibrate.py`

```python
"""Residual thresholds per comparable group, fitted on the calibration year.

Owner: C with B | Proposal step: 7
Reads: PREDICTIONS for calibration_years (configs/review.yaml), logistics model only
Writes: REVIEW_THRESHOLDS on S3 (with rule_version)
Run: python -m colombia_impo.review.calibrate
High freight alone is not an anomaly: thresholds are on the residual within comparable records.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame


def group_thresholds(predictions: DataFrame, group_cols: Sequence[str],
                     quantile: float, min_records: int) -> DataFrame:
    """Columns: *group_cols, records, threshold (residual quantile); only groups with records >= min_records."""
    raise NotImplementedError("C: group_thresholds")


def thresholds_with_fallback(predictions: DataFrame, fallback: Sequence[Sequence[str]],
                             quantile: float, min_records: int, rule_version: str) -> DataFrame:
    """Union of group_thresholds for every fallback level, with columns level and rule_version."""
    raise NotImplementedError("C: thresholds_with_fallback")


def main() -> int:
    """Read calibration predictions and review params, write thresholds; return exit code."""
    raise NotImplementedError("C: calibrate.main")


if __name__ == "__main__":
    raise SystemExit(main())
```

- [ ] **Step 2: Write** `src/colombia_impo/review/score.py`

```python
"""Score records with the frozen model and thresholds; output the review list.

Owner: C | Proposal step: 7
Reads: MODEL_LOGISTICS, REVIEW_THRESHOLDS, IMPORTS for the months to score
Writes: REVIEW_LIST on S3, partitioned by year/month
Run: python -m colombia_impo.review.score --months 2024-11
Output is a list of records to review, not a fraud label.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame


def assign_thresholds(predictions: DataFrame, thresholds: DataFrame,
                      fallback: Sequence[Sequence[str]]) -> DataFrame:
    """Attach the first fallback level whose group exists: adds level, group_records, threshold."""
    raise NotImplementedError("C: assign_thresholds")


def review_list(scored: DataFrame) -> DataFrame:
    """Keep residual > threshold. Columns: source_file, year, month, freight_usd, predicted_freight_usd,
    residual, threshold, level, group_records, quality flags, rule_version.
    """
    raise NotImplementedError("C: review_list")


def main() -> int:
    """Score --months, write REVIEW_LIST partitions; return exit code."""
    raise NotImplementedError("C: score.main")


if __name__ == "__main__":
    raise SystemExit(main())
```

Also create an empty `src/colombia_impo/review/__init__.py`.

- [ ] **Step 3: Write the skipped tests**

`tests/review/test_calibrate.py`:

```python
"""Tests for review.calibrate (owner C)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: C removes this when calibrate is written")


def test_group_thresholds_drops_small_groups() -> None:
    """With min_records=3, a group of two rows is absent from the output."""
    ...


def test_thresholds_with_fallback_records_rule_version() -> None:
    """Every output row carries the rule_version passed in."""
    ...
```

`tests/review/test_score.py`:

```python
"""Tests for review.score (owner C)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: C removes this when score is written")


def test_assign_thresholds_falls_back_to_coarser_level() -> None:
    """A record whose fine group has no threshold gets the hs2+transport_mode threshold."""
    ...


def test_review_list_keeps_only_records_above_threshold() -> None:
    """Residuals 0.5 and 2.0 with threshold 1.0 -> one record listed."""
    ...
```

- [ ] **Step 4: Run the test suite**

Run: `.venv/bin/python -m pytest -q -p no:cacheprovider tests`
Expected: `31 passed, 22 skipped`

- [ ] **Step 5: Commit**

```bash
git add src/colombia_impo/review tests/review
git commit -m "feat: add review scoring stubs

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 8: Incremental update stubs and Airflow DAG (owner D)

**Files:**
- Create: `src/colombia_impo/incremental/__init__.py`, `registry.py`, `update_month.py`, `dags/monthly_update_dag.py`
- Test: `tests/incremental/test_registry.py`, `test_update_month.py`

- [ ] **Step 1: Write** `src/colombia_impo/incremental/registry.py`

```python
"""Processing registry: which source file was processed, when, with what result.

Owner: D | Proposal step: 8
Reads/Writes: REGISTRY on S3 (one Parquet per entry, so concurrent writers never overwrite)
Rule: write the month's output first, then append a "success" entry. Never edit old entries.
"""

from __future__ import annotations

from dataclasses import dataclass

import pandas as pd

from colombia_impo.common.config import Settings

STATUSES = ("started", "success", "failed")


@dataclass(frozen=True)
class RegistryEntry:
    source_uri: str
    etag: str
    year: int
    month: int
    status: str            # one of STATUSES
    started_at: str        # ISO 8601 UTC
    finished_at: str       # ISO 8601 UTC, empty while started
    input_rows: int
    output_rows: int
    rule_version: str
    message: str = ""


def read_registry(settings: Settings) -> pd.DataFrame:
    """All entries as a DataFrame with RegistryEntry fields as columns; empty frame if none yet."""
    raise NotImplementedError("D: read_registry")


def is_processed(registry: pd.DataFrame, source_uri: str, etag: str) -> bool:
    """True if the latest entry for (source_uri, etag) has status "success"."""
    raise NotImplementedError("D: is_processed")


def append_entry(settings: Settings, entry: RegistryEntry) -> None:
    """Write one entry as a new file under REGISTRY. Raise ValueError for an unknown status."""
    raise NotImplementedError("D: append_entry")
```

- [ ] **Step 2: Write** `src/colombia_impo/incremental/update_month.py`

```python
"""Process one new month end to end; re-running a month must not duplicate rows.

Owner: D | Proposal step: 8 (demo: treat 2024-11 as the newly arrived file)
Steps: check registry -> clean month -> overwrite that partition -> refresh benchmarks
       -> score with the frozen model -> refresh review list -> register success
Run: python -m colombia_impo.incremental.update_month --month 2024-11 [--force]
"""

from __future__ import annotations

import pandas as pd
from pyspark.sql import SparkSession

from colombia_impo.common.config import Settings
from colombia_impo.incremental.registry import RegistryEntry


def find_new_months(manifest: pd.DataFrame, registry: pd.DataFrame) -> list[tuple[int, int]]:
    """(year, month) pairs in the manifest whose (s3_uri, etag) is not processed successfully."""
    raise NotImplementedError("D: find_new_months")


def clean_month(spark: SparkSession, settings: Settings, year: int, month: int) -> int:
    """Run the ingest for one month (dynamic partition overwrite); return rows written."""
    raise NotImplementedError("D: clean_month")


def refresh_benchmarks(spark: SparkSession, settings: Settings) -> None:
    """Rebuild benchmark tables with benchmark.build_benchmarks.build_all."""
    raise NotImplementedError("D: refresh_benchmarks")


def score_month(spark: SparkSession, settings: Settings, year: int, month: int) -> int:
    """Score the month with review.score and overwrite its REVIEW_LIST partition; return rows listed."""
    raise NotImplementedError("D: score_month")


def process_month(spark: SparkSession, settings: Settings, year: int, month: int) -> RegistryEntry:
    """Run the steps above in order, append "started" then "success" or "failed" registry entries."""
    raise NotImplementedError("D: process_month")


def main() -> int:
    """Parse --month YYYY-MM and --force, run process_month; return exit code."""
    raise NotImplementedError("D: update_month.main")


if __name__ == "__main__":
    raise SystemExit(main())
```

Also create an empty `src/colombia_impo/incremental/__init__.py`.

- [ ] **Step 3: Write** `dags/monthly_update_dag.py`

```python
"""Airflow DAG: the monthly update as dependent tasks.

Owner: D | Proposal step: 8 (Week 11 ETL and Airflow)
Needs an Airflow environment with this package installed (pip install -e .); Airflow is not in
requirements.txt. Each task calls one function from colombia_impo.incremental.update_month.
Task order: find_new_months -> clean_month -> refresh_benchmarks -> score_month -> register
"""

from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator


def _not_written_yet(**_: object) -> None:
    raise NotImplementedError("D: replace with calls into colombia_impo.incremental.update_month")


with DAG(
    dag_id="colombia_impo_monthly_update",
    start_date=datetime(2026, 11, 1),
    schedule=None,            # triggered manually for the demo
    catchup=False,
    tags=["dsan6000"],
) as dag:
    find_new = PythonOperator(task_id="find_new_months", python_callable=_not_written_yet)
    clean = PythonOperator(task_id="clean_month", python_callable=_not_written_yet)
    benchmarks = PythonOperator(task_id="refresh_benchmarks", python_callable=_not_written_yet)
    score = PythonOperator(task_id="score_month", python_callable=_not_written_yet)
    register = PythonOperator(task_id="register_success", python_callable=_not_written_yet)

    find_new >> clean >> benchmarks >> score >> register
```

- [ ] **Step 4: Write the skipped tests**

`tests/incremental/test_registry.py`:

```python
"""Tests for incremental.registry (owner D)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: D removes this when registry is written")


def test_is_processed_uses_latest_entry() -> None:
    """Entries success then failed for the same file -> False; failed then success -> True."""
    ...


def test_append_entry_rejects_unknown_status() -> None:
    """status "done" raises ValueError."""
    ...
```

`tests/incremental/test_update_month.py`:

```python
"""Tests for incremental.update_month (owner D)."""

import pytest

pytestmark = pytest.mark.skip(reason="stub: D removes this when update_month is written")


def test_find_new_months_skips_processed_files() -> None:
    """Manifest with 2024-10 (processed) and 2024-11 (not) -> [(2024, 11)]."""
    ...


def test_rerunning_a_month_does_not_duplicate_rows() -> None:
    """Run clean_month twice for the same month on a local path: row count unchanged."""
    ...
```

- [ ] **Step 5: Run the test suite**

Run: `.venv/bin/python -m pytest -q -p no:cacheprovider tests`
Expected: `31 passed, 26 skipped`

- [ ] **Step 6: Commit**

```bash
git add src/colombia_impo/incremental dags tests/incremental
git commit -m "feat: add incremental update stubs and Airflow DAG

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 9: Streamlit query prototype stubs (owner D)

**Files:**
- Create: `app/Home.py`, `app/data_access.py`, `app/pages/1_Cost_Overview.py`, `app/pages/2_Comparable_Groups.py`, `app/pages/3_Review_List.py`

- [ ] **Step 1: Write** `app/data_access.py`

```python
"""Read summary tables for the app. Never reads raw data or full IMPORTS.

Owner: D | Proposal: query prototype (cost overview, comparable groups, review list)
Uses DuckDB over S3 Parquet with the local AWS credentials; cache results with st.cache_data.
"""

from __future__ import annotations

import pandas as pd


def load_annual_trend() -> pd.DataFrame:
    """BENCHMARK_ANNUAL as a DataFrame."""
    raise NotImplementedError("D: load_annual_trend")


def load_group_burden(level: str) -> pd.DataFrame:
    """Rows of BENCHMARK_GROUPS for one level, e.g. "hs2"."""
    raise NotImplementedError("D: load_group_burden")


def load_review_list(year: int, month: int, transport_mode: str | None = None) -> pd.DataFrame:
    """REVIEW_LIST rows for one month, optionally one transport mode, sorted by residual - threshold."""
    raise NotImplementedError("D: load_review_list")
```

- [ ] **Step 2: Write** `app/Home.py`

```python
"""Streamlit entry page. Run: streamlit run app/Home.py

Owner: D
"""

import streamlit as st

st.set_page_config(page_title="Colombia Import Freight", layout="wide")
st.title("Colombia Import Freight Costs")
st.markdown(
    "- **Cost Overview**: freight burden over time and by group\n"
    "- **Comparable Groups**: historical benchmark and support for one group\n"
    "- **Review List**: records whose freight deviates from comparable history\n\n"
    "Listed records are leads for review, not findings of fraud."
)
```

- [ ] **Step 3: Write the three pages**

`app/pages/1_Cost_Overview.py`:

```python
"""Cost overview: annual trend and group burdens. Owner: D"""

import streamlit as st

from data_access import load_annual_trend, load_group_burden

st.title("Cost Overview")
try:
    st.line_chart(load_annual_trend(), x="fech_year", y="overall_burden")
    level = st.selectbox("Group by", ["hs2", "origin_country", "transport_mode", "entry_code"])
    st.dataframe(load_group_burden(level))
except NotImplementedError as error:
    st.info(f"Not built yet: {error}")
```

`app/pages/2_Comparable_Groups.py`:

```python
"""Comparable group lookup: benchmark and support for one group. Owner: D"""

import streamlit as st

from data_access import load_group_burden

st.title("Comparable Groups")
try:
    level = st.selectbox("Level", ["hs2", "origin_country", "transport_mode", "entry_code"])
    groups = load_group_burden(level)
    key = st.selectbox("Group", groups[level].tolist())
    st.dataframe(groups[groups[level] == key])
except NotImplementedError as error:
    st.info(f"Not built yet: {error}")
```

`app/pages/3_Review_List.py`:

```python
"""Review list: records above their comparable-group threshold. Owner: D"""

import streamlit as st

from data_access import load_review_list

st.title("Review List")
year = st.number_input("Year", min_value=2012, max_value=2024, value=2024)
month = st.number_input("Month", min_value=1, max_value=12, value=11)
mode = st.text_input("Transport mode code (optional)") or None
try:
    st.dataframe(load_review_list(int(year), int(month), mode))
except NotImplementedError as error:
    st.info(f"Not built yet: {error}")
```

- [ ] **Step 4: Check the app starts**

Run: `.venv/bin/python -c "import ast,pathlib; [ast.parse(p.read_text()) for p in pathlib.Path('app').rglob('*.py')]; print('ok')"`
Expected: `ok`

- [ ] **Step 5: Commit**

```bash
git add app
git commit -m "feat: add Streamlit query prototype stubs

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 10: Quarto report skeleton (whole team)

**Files:**
- Create: `report/_quarto.yml`, `report/index.qmd`, `report/references.bib`

- [ ] **Step 1: Write** `report/_quarto.yml`

```yaml
project:
  type: manuscript

manuscript:
  article: index.qmd

format:
  html:
    toc: true
    comments: false
  pdf: default

bibliography: references.bib
```

- [ ] **Step 2: Write** `report/references.bib`

```bibtex
@article{graziano2023trade,
  title  = {Trade Disruptions Along the Global Supply Chain},
  author = {Graziano, Alejandro and Tian, Yuan},
  year   = {2023}
}

@article{pulidopescador2024domestic,
  title  = {Domestic Effects of the Pandemic Induced Container Freight Disruption},
  author = {Pulido Pescador, Jos{\'e}},
  year   = {2024}
}
```

Before submission, check author names and add the journal or working-paper series for both entries.

- [ ] **Step 3: Write** `report/index.qmd`

```markdown
---
title: "Colombian Import Freight Costs: Benchmarks, Prediction and Review"
author:
  - name: Member A
  - name: Member B
  - name: Member C
  - name: Member D
abstract: |
  300-500 words. Written last by the whole team.
---

## Introduction {#sec-intro}

<!-- Owner: all. Three research questions, scope 2012-2024, why 2025 is excluded (ALADI to M49). -->

## Data and Pipeline {#sec-data}

<!-- Owner: A. Source on S3, file manifest, cleaning rules, quality flags, reconciliation table,
     Spark cluster evidence (executor table from results/pipeline/executor_evidence.csv). -->

## Cost Benchmarks (RQ1) {#sec-benchmark}

<!-- Owner: B. Metric definitions, trends, group comparisons with support, fixed basket.
     Figures read results/benchmark/*.csv. -->

## Out-of-Time Prediction (RQ2) {#sec-model}

<!-- Owner: C. Split, features, baseline vs logistics model, errors by month and group. -->

## Review Scoring (RQ3) {#sec-review}

<!-- Owner: C with B. Residual thresholds, fallback groups, review list examples, limits. -->

## Incremental Update and Query Prototype {#sec-system}

<!-- Owner: D. Registry, one-month update demo, Airflow DAG, Streamlit screenshots. -->

## Limitations {#sec-limits}

<!-- Owner: all. High cost is not fraud; a declaration is not always one shipment; no causal claims. -->

## Related Work {#sec-related}

<!-- Owner: all. Cite @graziano2023trade and @pulidopescador2024domestic. -->

## Reproducibility {#sec-repro}

<!-- Owner: D. Commands from README.md, configs/ versions, rule_version used. -->
```

- [ ] **Step 4: Commit**

```bash
git add report
git commit -m "docs: add Quarto report skeleton

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 11: Docs, results folders and README

**Files:**
- Create: `docs/interfaces.md`, `docs/data_dictionary.md`, `docs/cloud_usage_log.md`, `results/benchmark/.gitkeep`, `results/modeling/.gitkeep`, `results/review/.gitkeep`
- Modify: `README.md`, `docs/spark_pipeline.md`

- [ ] **Step 1: Write** `docs/interfaces.md`

```markdown
# Shared Interfaces

Code version: `src/colombia_impo/common/tables.py`. All tables are Parquet under `CURATED_URI`. Change a table's columns only after telling every reader listed here.

| Table (`tables.py` name) | Location | Writer | Readers | Key columns |
|---|---|---|---|---|
| `IMPORTS` | `imports_spark/year=/month=/` | A | B, C, D | see `data_dictionary.md` |
| `QUALITY_FLAGGED` | `quality/flagged_records/` | A | report | source_file, flag |
| `BENCHMARK_MONTHLY` | `benchmark/trend_monthly/` | B | app, report | fech_year, fech_month, metrics |
| `BENCHMARK_ANNUAL` | `benchmark/trend_annual/` | B | app, report | fech_year, metrics |
| `BENCHMARK_GROUPS` | `benchmark/group_burden/level=/` | B | app, review | level, group keys, metrics, fob_share, is_sparse |
| `BENCHMARK_FIXED_BASKET` | `benchmark/fixed_basket/` | B | report | fech_year, fixed_basket_burden, actual_burden, covered_weight |
| `MODEL_BASELINE`, `MODEL_LOGISTICS` | `models/baseline/`, `models/logistics/` | C | review, D | Spark PipelineModel |
| `PREDICTIONS` | `predictions/model=/year=/` | C | review | label, prediction, residual |
| `REVIEW_THRESHOLDS` | `review/thresholds/` | C | review, D | level, group keys, records, threshold, rule_version |
| `REVIEW_LIST` | `review_list/year=/month=/` | C, D | app | see `review/score.py` |
| `REGISTRY` | `registry/` | D | D | see `incremental/registry.py` |

"metrics" = records, fob_usd, freight_usd, net_weight_kg, overall_burden, freight_per_kg, median_record_burden (definitions in `benchmark/metrics.py`).
```

- [ ] **Step 2: Write** `docs/data_dictionary.md`

```markdown
# Data Dictionary: `IMPORTS`

Owner: A. One row per customs declaration record from the monthly Impo CSVs, 2012-2024.

| Column | Raw field | Type | Unit / code system | Meaning |
|---|---|---|---|---|
| year, month | source folder | int, string | — | Partition keys from the file's folder (`Impo_2024/01_Enero`) |
| fech_year, fech_month | FECH | int | — | Declaration year and month (FECH `2401` = 2024-01); used for analysis |
| origin_country | PAISGEN | string, 3 chars | ALADI code | Country of origin (leading zeros kept) |
| dispatch_country | PAISPRO | string, 3 chars | ALADI code | Country the goods came from; not the same as origin |
| transport_mode | VIATRANS | string | DANE mode code | 1 maritime, 3 road, 4 air, ... (confirm code 3 against the DANE dictionary) |
| entry_code | CODLUIN | string | DANE code | Entry point (customs location) |
| entry_name | LUIN | string | — | Entry point name |
| exporter_city | CUIDAEXP | string | — | Exporter city, free text |
| hs2 | NABAN | string, 2 chars | HS | First two digits of the tariff code |
| net_weight_kg | PNK | double | kg | Net weight |
| fob_usd | VAFODO | double | USD | FOB value |
| freight_usd | FLETE | double | USD | Declared freight |
| source_file | — | string | s3:// URI | Raw CSV the row came from |

Planned quality flags (added by A to `ingest_spark.py`): `flag_nonpositive_value`, `flag_invalid_month`, `flag_placeholder_freight` (rule in `configs/pipeline.yaml`).
```

- [ ] **Step 3: Write** `docs/cloud_usage_log.md`

```markdown
# Cloud Usage Log

Owner: A. One row per cluster session. Record shutdowns so the report can show resources were cleaned up.

| Date | Purpose | Master instance | Workers (count x type) | Start (UTC) | End (UTC) | Workers terminated? | Notes |
|---|---|---|---|---|---|---|---|
```

- [ ] **Step 4: Create result folders**

```bash
mkdir -p results/benchmark results/modeling results/review
touch results/benchmark/.gitkeep results/modeling/.gitkeep results/review/.gitkeep
```

- [ ] **Step 5: Update run commands in** `docs/spark_pipeline.md`

Replace the first heading line `# Spark pipeline` with `# Running the Spark Pipeline`, then replace every `.venv/bin/python pipeline/build_manifest.py` with `.venv/bin/python -m colombia_impo.pipeline.build_manifest`, every `.venv/bin/python pipeline/ingest_spark.py` with `.venv/bin/python -m colombia_impo.pipeline.ingest_spark`, `pipeline/logs/ingest_spark_log.csv` and `logs/ingest_spark_log.csv` with `results/pipeline/ingest_spark_log.csv`, `manifest/impo_manifest.csv` with `results/pipeline/impo_manifest.csv`, and in the cluster install step replace `python3 -m venv .venv && .venv/bin/pip install -r requirements.txt` with `python3 -m venv .venv && .venv/bin/pip install -r requirements.txt && .venv/bin/pip install -e .`.

Run: `grep -n "pipeline/" docs/spark_pipeline.md`
Expected: only lines containing `colombia_impo.pipeline` or `results/pipeline`.

- [ ] **Step 6: Replace** `README.md`

```markdown
# Colombia Import Logistics Costs (DSAN 6000 Final Project)

Raw data lives in the course S3 bucket; a PySpark pipeline writes cleaned Parquet to each member's own bucket. This repository holds code, small result tables and the report, never raw data or credentials.

## Setup

1. Install:

   ```bash
   uv venv .venv
   uv pip install --python .venv/bin/python -r requirements.txt
   uv pip install --python .venv/bin/python -e .
   ```

2. AWS credentials: paste the Learner Lab "AWS CLI" lines under `[default]` in `~/.aws/credentials` (they expire after a few hours).

3. S3 paths: `cp .env.example .env`, then set `CURATED_URI` to a bucket you can write to.

## Layout and owners

| Path | Owner | Proposal step |
|---|---|---|
| `src/colombia_impo/common/` | A (shared) | settings, Spark session, table locations, eligible sample |
| `src/colombia_impo/pipeline/` | A | 1-3 manifest, cleaning, quality, reconciliation, Spark evidence |
| `src/colombia_impo/benchmark/` | B | 4 cost benchmarks |
| `src/colombia_impo/modeling/` | C | 5-6 prediction and out-of-time evaluation |
| `src/colombia_impo/review/` | C with B | 7 review scoring |
| `src/colombia_impo/incremental/`, `dags/` | D | 8 incremental update, Airflow |
| `app/` | D | Streamlit query prototype |
| `report/` | all | Quarto final report |
| `configs/` | stage owners | tunable parameters (`rule_version` in `review.yaml`) |
| `docs/` | A | interfaces, data dictionary, cloud usage log, cluster how-to |
| `results/` | stage owners | small CSV outputs read by the report |
| `eda/` | — | submitted EDA progress report (frozen) |

Each stub function raises `NotImplementedError("<owner>: <name>")`; its test file is skipped until the owner removes the `pytestmark` line.

## Run the pipeline

```bash
.venv/bin/python -m colombia_impo.pipeline.build_manifest      # 1 file manifest
.venv/bin/python -m colombia_impo.pipeline.ingest_spark        # 2-3 cleaned Parquet
.venv/bin/python -m colombia_impo.benchmark.build_benchmarks   # 4 benchmarks
.venv/bin/python -m colombia_impo.modeling.train               # 5 models
.venv/bin/python -m colombia_impo.modeling.evaluate --split validation   # 6 evaluation
.venv/bin/python -m colombia_impo.review.calibrate             # 7 thresholds
.venv/bin/python -m colombia_impo.review.score --months 2024-11          # 7 review list
.venv/bin/python -m colombia_impo.incremental.update_month --month 2024-11  # 8 one-month update
streamlit run app/Home.py                                      # query prototype
```

On the EC2 cluster add `--master spark://<master-private-ip>:7077`; see `docs/spark_pipeline.md`.

## Tests

```bash
.venv/bin/python -m pytest          # tests/
.venv/bin/python -m pytest eda      # EDA tests
```
```

- [ ] **Step 7: Commit**

```bash
git add docs README.md results
git commit -m "docs: add interfaces, data dictionary, usage log and project README

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 12: Import check for every module and final verification

**Files:**
- Test: `tests/test_imports.py`

- [ ] **Step 1: Write the test** `tests/test_imports.py`

```python
"""Every package module imports cleanly, so stubs never break the build."""

import importlib
import pkgutil

import pytest

import colombia_impo

MODULES = sorted(
    info.name for info in pkgutil.walk_packages(colombia_impo.__path__, prefix="colombia_impo.")
)


@pytest.mark.parametrize("name", MODULES)
def test_module_imports(name: str) -> None:
    importlib.import_module(name)


def test_every_stage_package_exists() -> None:
    for stage in ("common", "pipeline", "benchmark", "modeling", "review", "incremental"):
        assert f"colombia_impo.{stage}" in MODULES
```

- [ ] **Step 2: Run the full suite**

Run: `.venv/bin/python -m pytest -q -p no:cacheprovider`
Expected: all non-stub tests pass (31 earlier + one per module + 1), 26 skipped, 0 failed.

Run: `.venv/bin/python -m pytest -q -p no:cacheprovider eda`
Expected: `12 passed`

- [ ] **Step 3: Check every stub names its owner**

Run: `grep -L "Owner:" $(grep -rl NotImplementedError src app dags) app/Home.py`
Expected: no output (every stub file, plus the app entry page, names its owner).

- [ ] **Step 4: Commit and push**

```bash
git add tests/test_imports.py
git commit -m "test: import every package module

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
git push origin main
```
