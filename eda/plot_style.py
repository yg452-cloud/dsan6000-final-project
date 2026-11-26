"""Shared figure style for every EDA figure in the report.

Figures are drawn about 10 inches wide so that, when the HTML page scales
them to its ~950px column, text renders close to its nominal point size.
"""

from __future__ import annotations

import sys
from pathlib import Path

import duckdb
import matplotlib

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "pipeline"))  # S3 settings are shared with the Spark pipeline

from config import Settings, load_settings  # noqa: E402

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

FIGURE_DIR = PROJECT_ROOT / "eda" / "figures"

FIG_WIDTH = 10.0
DPI = 200

# Reference categorical palette (dataviz skill), fixed order; slot 1 is the single-series color.
PRIMARY = "#2a78d6"
SERIES = ["#2a78d6", "#eb6834", "#1baf7a"]
SEQUENTIAL_CMAP = "Blues"
TEXT_PRIMARY = "#0b0b0b"
TEXT_SECONDARY = "#52514e"
GRID_COLOR = "#e6e5e1"

FONT_BASE = 14
FONT_TITLE = 17
FONT_TICK = 13
FONT_ANNOTATION = 12

MODE_LABELS = {"1": "Maritime", "4": "Air", "3": "Road", "5": "Mail", "6": "Multimodal",
               "8": "Inland waterways", "9": "Other", "7": "Fixed facilities"}

# Reads the Parquet written by pipeline/ingest_spark.py. year/month here are the
# declaration date (FECH), as in the original EDA; the partition keys (source
# folder) are kept as file_year/file_month.
ELIGIBLE_VIEW = """
CREATE OR REPLACE VIEW eligible AS
SELECT * EXCLUDE (year, month, fech_year, fech_month),
       year AS file_year, month AS file_month, fech_year AS year, fech_month AS month,
       log10(fob_usd) AS log_fob, log10(net_weight_kg) AS log_weight,
       log10(freight_usd) AS log_freight
FROM read_parquet('{imports_glob}', hive_partitioning = true)
WHERE fech_year BETWEEN 2012 AND 2024 AND fech_month BETWEEN 1 AND 12
  AND net_weight_kg > 0 AND fob_usd > 0 AND freight_usd > 0
  AND isfinite(net_weight_kg) AND isfinite(fob_usd) AND isfinite(freight_usd)
"""

USD_TICKS = {-3: "0.001", -2: "0.01", -1: "0.1", 0: "1", 1: "10", 2: "100", 3: "1k", 4: "10k",
             5: "100k", 6: "1M", 7: "10M", 8: "100M", 9: "1B"}
KG_TICKS = {-2: "0.01", -1: "0.1", 0: "1", 1: "10", 2: "100", 3: "1t", 4: "10t",
            5: "100t", 6: "1kt", 7: "10kt", 8: "100kt"}


def apply_style() -> None:
    plt.rcParams.update({
        "font.size": FONT_BASE,
        "axes.titlesize": FONT_TITLE,
        "axes.titleweight": "normal",
        "axes.titlelocation": "center",
        "axes.titlepad": 12,
        "axes.labelsize": FONT_BASE,
        "axes.labelcolor": TEXT_PRIMARY,
        "xtick.labelsize": FONT_TICK,
        "ytick.labelsize": FONT_TICK,
        "xtick.color": TEXT_SECONDARY,
        "ytick.color": TEXT_SECONDARY,
        "legend.fontsize": FONT_ANNOTATION,
        "legend.frameon": False,
        "figure.dpi": DPI,
        "savefig.dpi": DPI,
        "savefig.bbox": "tight",
        "savefig.pad_inches": 0.15,
    })


def style_axes(ax: plt.Axes, grid_axis: str = "both") -> None:
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(TEXT_SECONDARY)
    if grid_axis == "none":
        ax.grid(False)
    else:
        ax.grid(axis=grid_axis, color=GRID_COLOR, linewidth=0.8)
    ax.set_axisbelow(True)


def usd_tick(value: float, _pos: int | None = None) -> str:
    return USD_TICKS.get(int(round(value)), "")


def kg_tick(value: float, _pos: int | None = None) -> str:
    return KG_TICKS.get(int(round(value)), "")


def connect_s3(settings: Settings) -> duckdb.DuckDBPyConnection:
    """DuckDB connection that reads S3 with the local AWS credentials (~/.aws)."""
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs; INSTALL aws; LOAD aws;")
    con.execute(f"CREATE SECRET s3_project (TYPE s3, PROVIDER credential_chain, REGION '{settings.aws_region}')")
    return con


def connect() -> duckdb.DuckDBPyConnection:
    """Connection with the `eligible` view over the Spark-cleaned Parquet on S3."""
    settings = load_settings()
    FIGURE_DIR.mkdir(parents=True, exist_ok=True)
    con = connect_s3(settings)
    con.execute(ELIGIBLE_VIEW.format(imports_glob=settings.imports_glob))
    return con


def save(fig: plt.Figure, name: str) -> Path:
    path = FIGURE_DIR / name
    fig.savefig(path)
    plt.close(fig)
    return path
