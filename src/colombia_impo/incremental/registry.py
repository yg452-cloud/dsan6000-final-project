"""Append-only processing history. Each event is one Parquet object under REGISTRY."""

from __future__ import annotations

from dataclasses import asdict, dataclass, fields
from uuid import uuid4

import pandas as pd
import pyarrow as pa
import pyarrow.fs as fs
import pyarrow.parquet as pq

from colombia_impo.common.config import Settings
from colombia_impo.common.tables import REGISTRY, table_uri

STATUSES = ("started", "success", "failed")


@dataclass(frozen=True)
class RegistryEntry:
    source_uri: str
    etag: str
    year: int
    month: int
    status: str
    started_at: str        # ISO 8601 UTC, shared by all events in one attempt
    finished_at: str       # empty while started
    input_rows: int        # cleaned declarations passed to downstream stages
    output_rows: int       # records written to the month's review list
    rule_version: str
    message: str = ""


def _location(settings: Settings) -> tuple[fs.FileSystem, str]:
    uri = table_uri(settings, REGISTRY).rstrip("/")
    if uri.startswith("s3://"):
        return fs.S3FileSystem(region=settings.aws_region), uri.removeprefix("s3://")
    return fs.FileSystem.from_uri(uri)


def read_registry(settings: Settings) -> pd.DataFrame:
    """Return all events, preserving the schema when the registry is still empty."""
    storage, root = _location(settings)
    files = storage.get_file_info(fs.FileSelector(root, allow_not_found=True))
    paths = [f.path for f in files if f.type == fs.FileType.File and f.path.endswith(".parquet")]
    if paths:
        return pq.read_table(paths, filesystem=storage).to_pandas()
    return pd.DataFrame(columns=[field.name for field in fields(RegistryEntry)])


def latest_entry(registry: pd.DataFrame, year: int, month: int) -> pd.Series | None:
    """Return the month's latest attempt, whichever source version it processed.

    Attempts are ordered by start time, with the terminal event after its start event.
    """
    rows = registry.loc[(registry.year == year) & (registry.month == month)]
    if rows.empty:
        return None
    return rows.sort_values(["started_at", "finished_at"], kind="stable").iloc[-1]


def is_processed(registry: pd.DataFrame, year: int, month: int, source_uri: str, etag: str) -> bool:
    """True only when the month's latest attempt succeeded on this exact source version.

    The month's outputs come from its latest attempt, so an older success for the same version
    no longer counts once another version has been processed since.
    """
    latest = latest_entry(registry, year, month)
    return (latest is not None and latest.status == "success"
            and (latest.source_uri, latest.etag) == (source_uri, etag))


def append_entry(settings: Settings, entry: RegistryEntry) -> None:
    """Append one uniquely named event without rewriting earlier history."""
    if entry.status not in STATUSES:
        raise ValueError(f"Unknown registry status {entry.status!r}")
    storage, root = _location(settings)
    if isinstance(storage, fs.LocalFileSystem):
        storage.create_dir(root, recursive=True)
    path = f"{root}/{uuid4().hex}.parquet"
    table = pa.Table.from_pylist([asdict(entry)])
    if isinstance(storage, fs.LocalFileSystem):
        pq.write_table(table, path + ".tmp", filesystem=storage)
        storage.move(path + ".tmp", path)
    else:
        pq.write_table(table, path, filesystem=storage)
