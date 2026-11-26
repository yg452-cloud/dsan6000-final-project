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
