"""Project paths and S3 locations for the Spark pipeline.

S3 locations are read from the environment, falling back to the project-root
`.env` file (see `.env.example`). Credentials come from the normal AWS chain
(~/.aws/credentials), never from this repository.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[3]  # src/colombia_impo/common/config.py -> repo root
ENV_FILE = PROJECT_ROOT / ".env"
REQUIRED_KEYS = ("RAW_URI", "CURATED_URI", "AWS_REGION")

FIRST_YEAR = 2012
LAST_YEAR = 2024


@dataclass(frozen=True)
class Settings:
    raw_uri: str
    curated_uri: str
    aws_region: str

    @property
    def imports_uri(self) -> str:
        """Root of the year=/month= partitioned import Parquet written by pipeline/ingest_spark.py."""
        return f"{self.curated_uri}imports_spark/"

    @property
    def imports_glob(self) -> str:
        return f"{self.imports_uri}year=*/month=*/*.parquet"


def parse_env_file(path: Path) -> dict[str, str]:
    """Read simple KEY=VALUE lines; blank lines and # comments are ignored."""
    if not path.exists():
        return {}
    values = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def normalise_prefix(uri: str, key: str) -> str:
    if not uri.startswith("s3://"):
        raise ValueError(f"{key} must start with s3://, got {uri!r}")
    return uri if uri.endswith("/") else f"{uri}/"


def load_settings(env_file: Path = ENV_FILE) -> Settings:
    values = {**parse_env_file(env_file), **{k: os.environ[k] for k in REQUIRED_KEYS if k in os.environ}}
    missing = [k for k in REQUIRED_KEYS if not values.get(k)]
    if missing:
        raise ValueError(f"Missing {missing}; copy .env.example to .env and fill it in")
    return Settings(
        raw_uri=normalise_prefix(values["RAW_URI"], "RAW_URI"),
        curated_uri=normalise_prefix(values["CURATED_URI"], "CURATED_URI"),
        aws_region=values["AWS_REGION"],
    )


def split_s3_uri(uri: str) -> tuple[str, str]:
    """'s3://bucket/a/b/' -> ('bucket', 'a/b/')."""
    bucket, _, key = uri.removeprefix("s3://").partition("/")
    return bucket, key
