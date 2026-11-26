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
