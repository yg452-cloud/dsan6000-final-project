"""Redraw report Figures 1-5 in the shared style, from the same eligible sample.

  Figure 1: distribution of declared freight (log scale)
  Figure 2: annual aggregate freight burden
  Figure 3: freight burden for the five most frequent transport modes
  Figure 4: freight burden for the eight largest HS2 groups by FOB
  Figure 5: monthly freight burden heatmap

Usage: .venv/bin/python eda/core_figures.py
"""

from __future__ import annotations

import sys

import duckdb
import numpy as np
import pandas as pd

import plot_style as ps
from plot_style import plt

HIST_BIN_WIDTH = 0.1  # log10 units
HIST_RANGE = (-3, 9)  # USD 0.001 to 1 billion
TOP_MODES = 5
TOP_HS2 = 8
HIGHLIGHT_YEARS = (2019, 2022, 2024)
MONTH_NAMES = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
HS2_NAMES = {
    "84": "Machinery", "85": "Electrical equipment", "87": "Vehicles", "27": "Mineral fuels",
    "30": "Pharmaceuticals", "39": "Plastics", "29": "Organic chemicals", "10": "Cereals",
    "72": "Iron and steel", "90": "Optical and medical", "38": "Chemical products",
}


def figure_freight_distribution(con: duckdb.DuckDBPyConnection) -> None:
    low, high = HIST_RANGE
    bins = con.execute(f"""
        SELECT floor(log_freight / {HIST_BIN_WIDTH}) * {HIST_BIN_WIDTH} AS x,
               count(*) * 100.0 / sum(count(*)) OVER () AS pct
        FROM eligible GROUP BY 1 HAVING x >= {low} AND x < {high} ORDER BY 1
    """).df()
    fig, ax = plt.subplots(figsize=(ps.FIG_WIDTH, 4.6))
    ax.bar(bins.x + HIST_BIN_WIDTH / 2, bins.pct, width=HIST_BIN_WIDTH * 0.92, color=ps.PRIMARY)
    median = con.execute("SELECT median(log_freight) FROM eligible").fetchone()[0]
    ax.axvline(median, color=ps.TEXT_PRIMARY, linewidth=1.2, linestyle="--")
    ax.text(median + 0.1, bins.pct.max() * 0.98, f"median USD {10 ** median:,.0f}",
            fontsize=ps.FONT_ANNOTATION, va="top")
    ax.set_xlim(-2.6, 8.6)
    ax.xaxis.set_major_formatter(ps.usd_tick)
    ax.set_title("Distribution of declared freight, 2012–2024")
    ax.set_xlabel("Declared freight (USD, log scale)")
    ax.set_ylabel("Share of eligible records (%)")
    ps.style_axes(ax, grid_axis="y")
    ps.save(fig, "fig1_freight_distribution.png")


def figure_annual_burden(con: duckdb.DuckDBPyConnection) -> None:
    annual = con.execute("""
        SELECT year, sum(freight_usd) / sum(fob_usd) * 100 AS burden
        FROM eligible GROUP BY 1 ORDER BY 1
    """).df()
    fig, ax = plt.subplots(figsize=(ps.FIG_WIDTH, 4.4))
    ax.plot(annual.year, annual.burden, color=ps.PRIMARY, linewidth=2.5, marker="o", markersize=8)
    for row in annual[annual.year.isin(HIGHLIGHT_YEARS)].itertuples():
        ax.annotate(f"{row.burden:.2f}%", (row.year, row.burden), xytext=(0, 12),
                    textcoords="offset points", ha="center", fontsize=ps.FONT_ANNOTATION,
                    fontweight="bold")
    ax.set_ylim(0, 10)
    ax.set_xticks(annual.year)
    ax.set_title("Annual aggregate freight burden")
    ax.set_xlabel("Year")
    ax.set_ylabel("Total freight / total FOB (%)")
    ps.style_axes(ax, grid_axis="y")
    ps.save(fig, "fig2_annual_burden.png")


def draw_hbars(ax: plt.Axes, labels: list[str], values: np.ndarray, notes: list[str]) -> None:
    y = np.arange(len(labels))[::-1]
    ax.barh(y, values, color=ps.PRIMARY, height=0.68)
    ax.set_yticks(y, labels)
    for yi, value, note in zip(y, values, notes):
        ax.text(value + values.max() * 0.015, yi, f"{value:.2f}%  {note}", va="center",
                fontsize=ps.FONT_ANNOTATION, color=ps.TEXT_PRIMARY)
    ax.set_xlim(0, values.max() * 1.45)
    ax.set_xlabel("Total freight / total FOB (%)")
    ps.style_axes(ax, grid_axis="x")


def figure_modes(con: duckdb.DuckDBPyConnection) -> None:
    modes = con.execute(f"""
        SELECT transport_mode, count(*) AS n, sum(freight_usd) / sum(fob_usd) * 100 AS burden
        FROM eligible GROUP BY 1 ORDER BY n DESC LIMIT {TOP_MODES}
    """).df()
    notes = [f"(n = {n / 1e6:.2f}M)" if n >= 1e6 else f"(n = {n:,})" for n in modes.n]
    fig, ax = plt.subplots(figsize=(ps.FIG_WIDTH, 4.2))
    draw_hbars(ax, [ps.MODE_LABELS.get(m, m) for m in modes.transport_mode], modes.burden.to_numpy(), notes)
    ax.set_title("Freight burden by transport mode (five most frequent)")
    ax.set_ylabel("Transport mode")
    ps.save(fig, "fig3_mode_burden.png")


def figure_products(con: duckdb.DuckDBPyConnection) -> None:
    products = con.execute(f"""
        WITH g AS (SELECT hs2, sum(fob_usd) AS fob, sum(freight_usd) AS freight FROM eligible GROUP BY 1)
        SELECT hs2, fob / sum(fob) OVER () * 100 AS fob_share, freight / fob * 100 AS burden
        FROM g ORDER BY fob DESC LIMIT {TOP_HS2}
    """).df()
    labels = [f"HS {h} {HS2_NAMES.get(h, '')}".strip() for h in products.hs2]
    notes = [f"({s:.1f}% of FOB)" for s in products.fob_share]
    fig, ax = plt.subplots(figsize=(ps.FIG_WIDTH, 5.0))
    draw_hbars(ax, labels, products.burden.to_numpy(), notes)
    ax.set_title("Freight burden by product group (eight largest HS2 by FOB)")
    ax.set_ylabel("HS2 product group")
    ps.save(fig, "fig4_hs2_burden.png")


def figure_monthly_heatmap(con: duckdb.DuckDBPyConnection) -> None:
    monthly = con.execute("""
        SELECT year, month, sum(freight_usd) / sum(fob_usd) * 100 AS burden
        FROM eligible GROUP BY 1, 2
    """).df()
    grid = monthly.pivot(index="year", columns="month", values="burden").sort_index()
    fig, ax = plt.subplots(figsize=(ps.FIG_WIDTH, 6.4))
    image = ax.imshow(grid.to_numpy(), cmap=ps.SEQUENTIAL_CMAP, aspect="auto", vmin=3, vmax=10)
    threshold = 7.0  # switch label ink to white on the darker cells
    for (row, col), value in np.ndenumerate(grid.to_numpy()):
        ax.text(col, row, f"{value:.1f}", ha="center", va="center", fontsize=10,
                color="white" if value >= threshold else ps.TEXT_PRIMARY)
    ax.set_xticks(range(12), MONTH_NAMES)
    ax.set_yticks(range(len(grid)), grid.index)
    ax.tick_params(length=0)
    ax.set_title("Monthly freight burden, 2012–2024")
    ax.set_xlabel("Month")
    ax.set_ylabel("Year")
    for spine in ax.spines.values():
        spine.set_visible(False)
    cbar = fig.colorbar(image, ax=ax, fraction=0.035, pad=0.02)
    cbar.set_label("Total freight / total FOB (%)")
    cbar.outline.set_visible(False)
    ps.save(fig, "fig5_monthly_heatmap.png")


def main() -> None:
    ps.apply_style()
    con = ps.connect()
    figure_freight_distribution(con)
    figure_annual_burden(con)
    figure_modes(con)
    figure_products(con)
    figure_monthly_heatmap(con)


if __name__ == "__main__":
    try:
        main()
    except (FileNotFoundError, ValueError, duckdb.Error) as error:
        print(f"Figure build failed: {error}", file=sys.stderr)
        sys.exit(1)
