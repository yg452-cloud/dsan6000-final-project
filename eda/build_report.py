"""Build the updated EDA report from the team's original HTML.

Swaps Figures 1-5 for the restyled versions, adds Figures 6-8 with their own
sections, maps every figure to a research question, and writes a new
self-contained HTML file. The original file is left untouched.

Usage: .venv/bin/python eda/build_report.py
"""

from __future__ import annotations

import base64
import re
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
REPORT_DIR = PROJECT_ROOT / "eda" / "report"
FIGURE_DIR = PROJECT_ROOT / "eda" / "figures"
SOURCE_HTML = REPORT_DIR / "Colombia_Customs_EDA_original.html"
OUTPUT_HTML = REPORT_DIR / "Colombia_Customs_EDA.html"

CORE_FIGURES = [
    "fig1_freight_distribution.png",
    "fig2_annual_burden.png",
    "fig3_mode_burden.png",
    "fig4_hs2_burden.png",
    "fig5_monthly_heatmap.png",
]

RQ_TABLE = """<p>The figures are organised around the project's three research questions.</p><div class="table-wrap"><table><thead><tr><th>Research question</th><th>What we ask</th><th>Figures</th></tr></thead><tbody><tr><td>RQ1 Cost differences</td><td>How does the freight burden vary across time, products, countries, entry points and transport modes?</td><td>Figures 2, 3, 4, 5 and 7; composition check</td></tr><tr><td>RQ2 Prediction</td><td>Once value and weight are known, does logistics information still improve freight prediction?</td><td>Figures 1 and 6</td></tr><tr><td>RQ3 Cost review</td><td>Can benchmarks and predictions become a queryable, updatable review list?</td><td>Figure 8</td></tr></tbody></table></div>"""

NEW_SECTIONS = """<section id="scale"><h2>EDA 6  How much of freight do value and weight explain</h2><p>Question. Before building a prediction model, how closely does declared freight follow cargo scale, and how much variation remains at a given scale? Panels A and B bin all eligible records on log scales; the solid line is the median freight in each bin and the dashed lines are the 10th and 90th percentiles. Panel C repeats the median for the three transport modes with material volume.</p><figure><img src="{fig6}" alt="Two density plots of log freight against log FOB value and log net weight, and median freight curves by transport mode"><figcaption>Figure 6. Freight against FOB value and net weight, and median freight by transport mode</figcaption></figure><p>Insight. Log freight correlates strongly with log FOB value (r = {corr_fob:.2f}) and log net weight (r = {corr_weight:.2f}), so a value-and-weight baseline is a sensible starting model. The spread at a fixed scale is still wide: for declarations near USD 3,000 FOB, the 90th-percentile freight is about {spread:.0f} times the 10th percentile. Panel C shows that, at the same FOB value, the median freight curve differs by transport mode, especially for large declarations.</p><p>Implication. The residual spread is the room that logistics context (mode, product, country, entry point, month) must explain; the mode curves give a first sign that it can. Horizontal bands near USD 0.01–0.04 indicate rounded or placeholder freight values; they should be flagged before modelling rather than treated as real transport prices.</p></section><section id="geography"><h2>EDA 7  Do origin countries and entry points differ</h2><p>Question. Do freight burdens differ across the origin countries and entry locations that define a trade channel? Panels show the twelve largest origin countries (ALADI codes) and the ten largest entry locations by eligible FOB value, ranked by burden, with the pooled 2012–2024 ratio as the reference line.</p><figure><img src="{fig7}" alt="Horizontal bars of freight to FOB burden for the top origin countries and entry locations"><figcaption>Figure 7. Freight burden by origin country and entry location, 2012–2024 pooled</figcaption></figure><p>Insight. The twelve countries cover {country_share:.0%} of eligible FOB, and their burdens range from {france:.1%} for France to {argentina:.1%} for Argentina. China accounts for {china_share:.0%} of FOB at {china:.1%}, above the all-import ratio of {overall:.1%}. Among entry points, which cover {entry_share:.0%} of FOB, Buenaventura on the Pacific reaches {bun:.1%}, Cartagena {ctg:.1%}, and inland Bogotá, mostly air cargo, {bog:.1%}.</p><p>Implication. Country and entry differences mix product, mode and distance effects, so they do not identify an expensive route. They do show that the benchmark must condition on country and entry context instead of using one national threshold.</p></section><section id="support"><h2>EDA 8  Do trade channels have enough records for benchmarks</h2><p>Question. If benchmarks are built per trade channel (origin country × entry location × transport mode) and per year, how many records support each comparison? Panel A shows the distribution of channel-year sizes; Panel B compares the share of channel-years, records and FOB value in each size band.</p><figure><img src="{fig8}" alt="Histogram of records per channel-year and grouped bars of channel, record and FOB shares by size band"><figcaption>Figure 8. Record support for channel-level benchmarks</figcaption></figure><p>Insight. There are {channel_years:,.0f} channel-years and the median has only {median_channel:.0f} records. {lt30_channels:.0%} of channel-years have fewer than 30 records, yet they hold only {lt30_records:.1%} of records and {lt30_fob:.1%} of FOB. Channel-years with at least 1,000 records hold {big_records:.0%} of records.</p><p>Implication. Channel-level thresholds can cover almost all records, but most channels are too sparse to calibrate their own. The review score needs a minimum-support rule with a fallback to coarser groups such as HS2 × transport mode, and each flagged record should show which comparison group was used.</p></section>"""

SUMMARY_ROWS = """<tr><td>Scale relationship</td><td>Value and weight explain much of freight (r = {corr_fob:.2f} and {corr_weight:.2f}), but a wide spread remains and differs by mode, motivating the contextual prediction model.</td></tr><tr><td>Country and entry differences</td><td>Burdens range from {france:.1%} to {argentina:.1%} across major origin countries and from {ipi:.1%} to {trb:.1%} across entry points.</td></tr><tr><td>Benchmark support</td><td>{lt30_channels:.0%} of channel-years have fewer than 30 records but hold {lt30_records:.1%} of records, so review thresholds need fallback groups.</td></tr>"""


def data_uri(path: Path) -> str:
    if not path.exists():
        raise FileNotFoundError(f"{path} not found; run core_figures.py and supplementary_figures.py first")
    return "data:image/png;base64," + base64.b64encode(path.read_bytes()).decode("ascii")


def read_stats() -> dict[str, float]:
    import pandas as pd

    stats = pd.read_csv(FIGURE_DIR / "supplementary_stats.csv", index_col=0)["value"].to_dict()
    countries = pd.read_csv(FIGURE_DIR / "fig7_countries.csv", dtype={"key": str}).set_index("key")
    entries = pd.read_csv(FIGURE_DIR / "fig7_entries.csv").set_index("key")
    return {
        "corr_fob": stats["corr_fob"], "corr_weight": stats["corr_weight"],
        "spread": stats["p90_over_p10_at_3k_fob"], "overall": stats["overall_burden"],
        "country_share": stats["top_country_fob_share"], "entry_share": stats["top_entry_fob_share"],
        "france": countries.loc["275", "burden"], "argentina": countries.loc["063", "burden"],
        "china": countries.loc["215", "burden"], "china_share": countries.loc["215", "fob_share"],
        "bun": entries.loc["BUN", "burden"], "ctg": entries.loc["CTG", "burden"],
        "bog": entries.loc["BOG", "burden"], "ipi": entries.loc["IPI", "burden"],
        "trb": entries.loc["TRB", "burden"],
        "channel_years": stats["channel_years"], "median_channel": stats["median_records_per_channel"],
        "lt30_channels": stats["share_channels_lt30"], "lt30_records": stats["share_records_lt30"],
        "lt30_fob": stats["share_fob_lt30"], "big_records": stats["share_records_1000plus"],
    }


def replace_once(html: str, old: str, new: str) -> str:
    if html.count(old) != 1:
        raise ValueError(f"Expected exactly one match for: {old[:70]}")
    return html.replace(old, new)


def swap_core_images(html: str) -> str:
    images = re.findall(r'src="data:image/png;base64,[A-Za-z0-9+/=]+"', html)
    if len(images) != len(CORE_FIGURES):
        raise ValueError(f"Expected {len(CORE_FIGURES)} embedded figures, found {len(images)}")
    for old, name in zip(images, CORE_FIGURES):
        html = html.replace(old, f'src="{data_uri(FIGURE_DIR / name)}"', 1)
    return html


def build() -> Path:
    html = SOURCE_HTML.read_text(encoding="utf-8")
    values = read_stats()
    html = swap_core_images(html)
    html = replace_once(html, "</style>",
                        "figcaption{font-size:15px;color:#18232c}</style>")
    html = replace_once(html, "Monthly denominators must accompany later trend comparisons.</p></section>",
                        "Monthly denominators must accompany later trend comparisons.</p>" + RQ_TABLE + "</section>")
    html = replace_once(html, '<a href="#summary">Summary</a>',
                        '<a href="#scale">Scale relationship</a><a href="#geography">Countries and entry points</a>'
                        '<a href="#support">Benchmark support</a><a href="#summary">Summary</a>')
    sections = NEW_SECTIONS.format(fig6=data_uri(FIGURE_DIR / "fig6_scale_relationship.png"),
                                   fig7=data_uri(FIGURE_DIR / "fig7_country_entry_burden.png"),
                                   fig8=data_uri(FIGURE_DIR / "fig8_channel_support.png"), **values)
    html = replace_once(html, '<section id="summary">', sections + '<section id="summary">')
    html = replace_once(html, "<tr><td>Review interpretation</td>",
                        SUMMARY_ROWS.format(**values) + "<tr><td>Review interpretation</td>")
    html = replace_once(html, "and complete coverage of the plotted freight histogram.</p>",
                        "and complete coverage of the plotted freight histogram.</p><p>All eight figures are "
                        "redrawn in one shared style from a core-field Parquet table: <code>pipeline/ingest_spark.py</code> "
                        "(PySpark) parses the raw CSVs on S3 into partitioned Parquet, <code>eda/core_figures.py</code> draws Figures 1–5, "
                        "<code>eda/supplementary_figures.py</code> draws Figures 6–8, and "
                        "<code>eda/build_report.py</code> assembles this page. The rebuilt sample matches the "
                        "eligible counts and annual ratios reported above.</p>")
    html = replace_once(html, "<footer>Five figures", "<footer>Eight figures")
    OUTPUT_HTML.write_text(html, encoding="utf-8")
    return OUTPUT_HTML


if __name__ == "__main__":
    try:
        output = build()
    except (FileNotFoundError, ValueError, KeyError) as error:
        print(f"Report build failed: {error}", file=sys.stderr)
        sys.exit(1)
    print(f"Wrote {output} ({output.stat().st_size / 1e6:.1f} MB)")
