"""Supplementary report Figures 6-8, drawn in the shared style.

  Figure 6 (prediction): freight vs FOB value and net weight, plus mode curves
  Figure 7 (cost differences): freight burden by origin country and entry point
  Figure 8 (review): how many records each trade channel has per year

Writes PNGs plus the summary tables behind them to eda/figures/.

Usage: .venv/bin/python eda/supplementary_figures.py
"""

from __future__ import annotations

import sys

import duckdb
import numpy as np
import pandas as pd
from matplotlib.colors import LogNorm

import plot_style as ps
from plot_style import plt

LOG_BIN_WIDTH = 0.1  # log10 units for the 2D histogram and binned quantiles
MIN_RECORDS_PER_BIN = 1_000  # quantile lines are drawn only where bins are well supported
REFERENCE_FOB_LOG = 3.5  # about USD 3,000 FOB, where the spread is reported
TOP_COUNTRIES = 12
TOP_ENTRIES = 10
SPARSE_THRESHOLDS = (30, 100)
SIZE_BUCKETS = ["<30", "30-99", "100-999", "1,000+"]
CURVE_MODES = ["1", "4", "3"]  # maritime, air, road: the three modes with real volume

# ALADI origin codes -> names. Verified against the most frequent exporter cities
# per code in the data (see country_check.csv written alongside the figures).
COUNTRY_NAMES = {
    "249": "United States", "215": "China", "493": "Mexico", "105": "Brazil",
    "023": "Germany", "399": "Japan", "190": "South Korea", "386": "Italy",
    "361": "India", "245": "Spain", "063": "Argentina", "589": "Peru",
    "275": "France", "149": "Canada",
}


# ---------------------------------------------------------------- Figure 6

def binned_quantiles(con: duckdb.DuckDBPyConnection, x_col: str, by_mode: bool) -> pd.DataFrame:
    mode_select = "transport_mode," if by_mode else ""
    mode_filter = f"AND transport_mode IN ({','.join(repr(m) for m in CURVE_MODES)})" if by_mode else ""
    return con.execute(f"""
        SELECT {mode_select} floor({x_col} / {LOG_BIN_WIDTH}) * {LOG_BIN_WIDTH} + {LOG_BIN_WIDTH / 2} AS x,
               count(*) AS n,
               quantile_cont(log_freight, 0.1) AS p10,
               quantile_cont(log_freight, 0.5) AS p50,
               quantile_cont(log_freight, 0.9) AS p90
        FROM eligible WHERE TRUE {mode_filter}
        GROUP BY ALL HAVING count(*) >= {MIN_RECORDS_PER_BIN} ORDER BY ALL
    """).df()


def density_grid(con: duckdb.DuckDBPyConnection, x_col: str) -> pd.DataFrame:
    return con.execute(f"""
        SELECT floor({x_col} / {LOG_BIN_WIDTH}) * {LOG_BIN_WIDTH} AS x,
               floor(log_freight / {LOG_BIN_WIDTH}) * {LOG_BIN_WIDTH} AS y,
               count(*) AS n
        FROM eligible GROUP BY ALL
    """).df()


def draw_density_panel(ax: plt.Axes, grid: pd.DataFrame, quantiles: pd.DataFrame,
                       x_formatter: object) -> plt.cm.ScalarMappable:
    x_edges = np.arange(-3, 9.01, LOG_BIN_WIDTH)
    y_edges = np.arange(-3, 8.01, LOG_BIN_WIDTH)
    counts, _, _ = np.histogram2d(grid.x + LOG_BIN_WIDTH / 2, grid.y + LOG_BIN_WIDTH / 2,
                                  bins=[x_edges, y_edges], weights=grid.n)
    mesh = ax.pcolormesh(x_edges, y_edges, np.ma.masked_equal(counts.T, 0),
                         cmap=ps.SEQUENTIAL_CMAP, norm=LogNorm(vmin=10), rasterized=True)
    ax.plot(quantiles.x, quantiles.p50, color=ps.TEXT_PRIMARY, linewidth=2.2, label="Median")
    ax.plot(quantiles.x, quantiles.p10, color=ps.TEXT_PRIMARY, linewidth=1.3, linestyle="--",
            label="10th / 90th percentile")
    ax.plot(quantiles.x, quantiles.p90, color=ps.TEXT_PRIMARY, linewidth=1.3, linestyle="--")
    ax.xaxis.set_major_formatter(x_formatter)
    ax.yaxis.set_major_formatter(ps.usd_tick)
    ax.set_xlim(-1, 8)
    ax.set_ylim(-2.5, 7)
    ps.style_axes(ax)
    return mesh


def draw_mode_curves(ax: plt.Axes, mode_q: pd.DataFrame, overall: float) -> None:
    for color, code in zip(ps.SERIES, CURVE_MODES):
        part = mode_q[mode_q.transport_mode == code]
        label = ps.MODE_LABELS[code]
        ax.plot(part.x, part.p50, color=color, linewidth=2.5, label=label)
    offset = np.log10(overall)
    ax.plot([0, 8], [offset, 8 + offset], color=ps.TEXT_SECONDARY, linewidth=1.2, linestyle=":")
    ax.text(5.2, 5.2 + offset - 0.6, f"freight = {overall:.1%} of FOB\n(all imports)",
            fontsize=ps.FONT_ANNOTATION, color=ps.TEXT_SECONDARY, ha="left", va="top")
    ax.set_xlabel("FOB value (USD, log scale)")
    ax.set_ylabel("Median freight (USD, log scale)")
    ax.xaxis.set_major_formatter(ps.usd_tick)
    ax.yaxis.set_major_formatter(ps.usd_tick)
    ax.set_xlim(-1, 8.6)
    ax.set_ylim(-2.5, 7)
    ax.legend(loc="upper left")
    ps.style_axes(ax)


def figure_scale(con: duckdb.DuckDBPyConnection) -> dict[str, float]:
    fob_q, weight_q = binned_quantiles(con, "log_fob", False), binned_quantiles(con, "log_weight", False)
    mode_q = binned_quantiles(con, "log_fob", True)
    corr_fob, corr_weight, overall = con.execute("""
        SELECT corr(log_fob, log_freight), corr(log_weight, log_freight), sum(freight_usd) / sum(fob_usd)
        FROM eligible""").fetchone()

    fig = plt.figure(figsize=(ps.FIG_WIDTH, 10.5))
    grid = fig.add_gridspec(2, 2, height_ratios=[1, 1.05], hspace=0.42, wspace=0.34)
    ax_fob, ax_weight, ax_mode = fig.add_subplot(grid[0, 0]), fig.add_subplot(grid[0, 1]), fig.add_subplot(grid[1, :])

    mesh = draw_density_panel(ax_fob, density_grid(con, "log_fob"), fob_q, ps.usd_tick)
    draw_density_panel(ax_weight, density_grid(con, "log_weight"), weight_q, ps.kg_tick)
    ax_fob.set_title(f"A. Freight vs FOB value (r = {corr_fob:.2f})")
    ax_weight.set_title(f"B. Freight vs net weight (r = {corr_weight:.2f})")
    ax_fob.set_xlabel("FOB value (USD, log scale)")
    ax_weight.set_xlabel("Net weight (kg, log scale)")
    ax_fob.set_ylabel("Declared freight (USD, log scale)")
    ax_weight.set_ylabel("Declared freight (USD, log scale)")
    ax_fob.legend(loc="upper left", fontsize=10.5)
    cbar = fig.colorbar(mesh, ax=[ax_fob, ax_weight], fraction=0.025, pad=0.02)
    cbar.set_label("Records per cell")
    cbar.outline.set_visible(False)

    draw_mode_curves(ax_mode, mode_q, overall)
    ax_mode.set_title("C. Median freight by transport mode")
    ps.save(fig, "fig6_scale_relationship.png")

    mid = fob_q.iloc[(fob_q.x - REFERENCE_FOB_LOG).abs().argsort()[:1]].iloc[0]
    pd.concat([fob_q.assign(panel="fob"), weight_q.assign(panel="weight"),
               mode_q.assign(panel="fob_by_mode")]).to_csv(ps.FIGURE_DIR / "fig6_binned_quantiles.csv", index=False)
    return {"corr_fob": corr_fob, "corr_weight": corr_weight,
            "p90_over_p10_at_3k_fob": 10 ** (mid.p90 - mid.p10)}


# ---------------------------------------------------------------- Figure 7

def group_burden(con: duckdb.DuckDBPyConnection, key_sql: str, limit: int) -> pd.DataFrame:
    return con.execute(f"""
        WITH g AS (
          SELECT {key_sql} AS key, count(*) AS records, sum(fob_usd) AS fob, sum(freight_usd) AS freight
          FROM eligible GROUP BY 1)
        SELECT key, records, fob / sum(fob) OVER () AS fob_share, freight / fob AS burden
        FROM g ORDER BY fob DESC LIMIT {limit}
    """).df()


def entry_names(con: duckdb.DuckDBPyConnection) -> dict[str, str]:
    rows = con.execute("SELECT entry_code, mode(entry_name) FROM eligible GROUP BY 1").fetchall()
    return {code: (name or code).title() for code, name in rows}


def draw_burden_bars(ax: plt.Axes, frame: pd.DataFrame, labels: list[str], overall: float) -> None:
    order = frame.assign(label=labels).sort_values("burden")
    y = np.arange(len(order))
    ax.barh(y, order.burden * 100, color=ps.PRIMARY, height=0.68)
    ax.set_yticks(y, order.label)
    for yi, (burden, share) in enumerate(zip(order.burden, order.fob_share)):
        share_text = f"{share:.0%}" if share >= 0.01 else "<1%"
        ax.text(burden * 100 + 0.12, yi, f"{burden:.1%}  ({share_text} of FOB)", va="center",
                fontsize=ps.FONT_ANNOTATION, color=ps.TEXT_PRIMARY,
                bbox={"facecolor": "white", "edgecolor": "none", "pad": 1})
    ax.axvline(overall * 100, color=ps.TEXT_PRIMARY, linewidth=1.2, linestyle="--", zorder=0)
    ax.text(overall * 100, len(order) - 0.35, f" all imports {overall:.1%}",
            fontsize=ps.FONT_ANNOTATION, va="bottom")
    ax.set_xlabel("Total freight / total FOB (%)")
    ax.set_xlim(0, order.burden.max() * 100 * 1.5)
    ps.style_axes(ax, grid_axis="x")


def figure_geography(con: duckdb.DuckDBPyConnection) -> dict[str, float]:
    overall = con.execute("SELECT sum(freight_usd) / sum(fob_usd) FROM eligible").fetchone()[0]
    countries = group_burden(con, "origin_country", TOP_COUNTRIES)
    entries = group_burden(con, "entry_code", TOP_ENTRIES)
    names = entry_names(con)

    fig, (ax_country, ax_entry) = plt.subplots(2, 1, figsize=(ps.FIG_WIDTH, 11.5),
                                               gridspec_kw={"height_ratios": [TOP_COUNTRIES, TOP_ENTRIES],
                                                            "hspace": 0.35})
    draw_burden_bars(ax_country, countries,
                     [f"{COUNTRY_NAMES.get(c, 'Code ' + c)} ({c})" for c in countries.key], overall)
    draw_burden_bars(ax_entry, entries, [f"{names.get(c, c)} ({c})" for c in entries.key], overall)
    ax_country.set_title(f"A. Top {TOP_COUNTRIES} origin countries by FOB value")
    ax_entry.set_title(f"B. Top {TOP_ENTRIES} entry locations by FOB value")
    ax_country.set_ylabel("Origin country (ALADI code)")
    ax_entry.set_ylabel("Entry location (code)")
    ps.save(fig, "fig7_country_entry_burden.png")

    countries.to_csv(ps.FIGURE_DIR / "fig7_countries.csv", index=False)
    entries.assign(name=[names.get(c, c) for c in entries.key]).to_csv(ps.FIGURE_DIR / "fig7_entries.csv", index=False)
    return {"overall_burden": overall,
            "top_country_fob_share": countries.fob_share.sum(),
            "top_entry_fob_share": entries.fob_share.sum()}


# ---------------------------------------------------------------- Figure 8

def channel_sizes(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    return con.execute("""
        SELECT year, origin_country, entry_code, transport_mode,
               count(*) AS records, sum(fob_usd) AS fob
        FROM eligible GROUP BY ALL
    """).df()


def size_bucket(records: pd.Series) -> pd.Series:
    low, high = SPARSE_THRESHOLDS
    return pd.cut(records, bins=[0, low - 1, high - 1, 999, np.inf], labels=SIZE_BUCKETS)


def draw_channel_histogram(ax: plt.Axes, channels: pd.DataFrame) -> None:
    bins = np.logspace(0, np.log10(channels.records.max()) + 0.1, 45)
    ax.hist(channels.records, bins=bins, color=ps.PRIMARY, edgecolor="white", linewidth=0.6)
    ax.set_xscale("log")
    for threshold, side in zip(SPARSE_THRESHOLDS, ("right", "left")):
        ax.axvline(threshold, color=ps.TEXT_PRIMARY, linewidth=1.2, linestyle="--")
        x_text = threshold / 1.08 if side == "right" else threshold * 1.08
        ax.text(x_text, ax.get_ylim()[1] * 0.93, f"{threshold} records", fontsize=ps.FONT_ANNOTATION,
                ha=side, va="top", bbox={"facecolor": "white", "edgecolor": "none", "pad": 1})
    ax.set_xlabel("Records per channel-year (log scale)")
    ax.set_ylabel("Number of channel-years")
    ps.style_axes(ax, grid_axis="y")


def draw_bucket_shares(ax: plt.Axes, shares: pd.DataFrame) -> None:
    x = np.arange(len(SIZE_BUCKETS))
    width = 0.27
    series = [("channels", "Share of channel-years"), ("records", "Share of records"), ("fob", "Share of FOB value")]
    for offset, (column, label), color in zip((-width, 0, width), series, ps.SERIES):
        values = shares[column] * 100
        bars = ax.bar(x + offset, values, width=width - 0.03, color=color, label=label)
        ax.bar_label(bars, labels=[f"{v:.0f}%" if v >= 1 else f"{v:.1f}%" for v in values],
                     fontsize=10.5, padding=2, color=ps.TEXT_PRIMARY)
    ax.set_xticks(x, [f"{b} records" for b in SIZE_BUCKETS])
    ax.set_xlabel("Channel-year size band")
    ax.set_ylabel("Share of total (%)")
    ax.set_ylim(0, 108)
    ax.legend(loc="upper left")
    ps.style_axes(ax, grid_axis="y")


def figure_channels(con: duckdb.DuckDBPyConnection) -> dict[str, float]:
    channels = channel_sizes(con)
    channels = channels.assign(bucket=size_bucket(channels.records))
    shares = (channels.groupby("bucket", observed=False)
              .agg(channels=("records", "size"), records=("records", "sum"), fob=("fob", "sum")))
    shares = shares / shares.sum()

    fig, (ax_hist, ax_share) = plt.subplots(2, 1, figsize=(ps.FIG_WIDTH, 10), gridspec_kw={"hspace": 0.4})
    draw_channel_histogram(ax_hist, channels)
    ax_hist.set_title(f"A. Records per channel-year ({len(channels):,} channel-years)")
    draw_bucket_shares(ax_share, shares)
    ax_share.set_title("B. Shares by channel size band")
    ps.save(fig, "fig8_channel_support.png")

    shares.to_csv(ps.FIGURE_DIR / "fig8_bucket_shares.csv")
    return {"channel_years": len(channels),
            "share_channels_lt30": shares.loc["<30", "channels"],
            "share_records_lt30": shares.loc["<30", "records"],
            "share_fob_lt30": shares.loc["<30", "fob"],
            "share_records_1000plus": shares.loc["1,000+", "records"],
            "median_records_per_channel": channels.records.median()}


def write_country_check(con: duckdb.DuckDBPyConnection) -> None:
    """Top exporter cities per origin code, used to verify COUNTRY_NAMES."""
    con.execute(f"""
        COPY (
          WITH top AS (SELECT origin_country FROM eligible GROUP BY 1 ORDER BY sum(fob_usd) DESC LIMIT {TOP_COUNTRIES}),
          cities AS (
            SELECT origin_country, exporter_city, count(*) n,
                   row_number() OVER (PARTITION BY origin_country ORDER BY count(*) DESC) rk
            FROM eligible WHERE origin_country IN (SELECT origin_country FROM top) GROUP BY 1, 2)
          SELECT origin_country, string_agg(exporter_city, ' | ' ORDER BY rk) AS top_cities
          FROM cities WHERE rk <= 5 GROUP BY 1 ORDER BY 1
        ) TO '{ps.FIGURE_DIR / "country_check.csv"}' (HEADER)
    """)


def main() -> None:
    ps.apply_style()
    con = ps.connect()
    write_country_check(con)
    stats = {**figure_scale(con), **figure_geography(con), **figure_channels(con)}
    pd.Series(stats).to_csv(ps.FIGURE_DIR / "supplementary_stats.csv", header=["value"])
    for key, value in stats.items():
        print(f"{key}: {value:,.4f}")


if __name__ == "__main__":
    try:
        main()
    except (FileNotFoundError, ValueError, duckdb.Error) as error:
        print(f"Figure build failed: {error}", file=sys.stderr)
        sys.exit(1)
