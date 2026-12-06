# Supplementary EDA Figures (Figures 6–8)

Data: the 156 Impo CSVs for 2012–2024. The sample is the 41,380,303 records with a valid month and positive weight, FOB value and freight (the same definition as the teammate's EDA; annual ratios match exactly).

Reproduce (the figures read the Parquet written by the Spark pipeline on S3; see the root `README.md` for setup):

```bash
.venv/bin/python -m colombia_impo.pipeline.build_manifest  # list the 156 monthly CSVs on S3
.venv/bin/python -m colombia_impo.pipeline.ingest_spark    # PySpark: clean and write <CURATED_URI>imports_spark/ (about 11 minutes locally)
.venv/bin/python eda/core_figures.py          # redraw Figures 1–5 in the shared style
.venv/bin/python eda/supplementary_figures.py # Figures 6–8 and summary tables
.venv/bin/python eda/build_report.py          # build eda/report/Colombia_Customs_EDA.html
```

`build_report.py` edits the team's original EDA page, which is no longer tracked. Restore it first with
`git show 5af2d3a:eda/report/Colombia_Customs_EDA_original.html > eda/report/Colombia_Customs_EDA_original.html`.

| Figure | Research question | File |
|---|---|---|
| Figure 6 | RQ2 out-of-time prediction: does logistics information improve prediction beyond value and weight | `fig6_scale_relationship.png` |
| Figure 7 | RQ1 cost differences: how freight burden varies by country and entry point | `fig7_country_entry_burden.png` |
| Figure 8 | RQ3 cost review: do channel-level benchmarks have enough records | `fig8_channel_support.png` |

## Figure 6 · RQ2 Scale relationship

- Log freight correlates with log FOB at r = 0.86 and with log weight at r = 0.83, so a scale baseline model is a reasonable starting point.
- Spread at a given scale is large: for records near USD 3,000 FOB, the 90th-percentile freight is about 24 times the 10th percentile. This residual is the room logistics information can still explain.
- Panel C: at the same FOB value, median freight curves differ clearly by transport mode. For large shipments, maritime stays close to the overall 5.4% reference line, while air and code 3 are lower. This directly supports adding transport mode and other logistics features.
- Several horizontal bands at USD 0.01–0.04 at the bottom of the plot show many rounded or placeholder freight values. Flag them separately before modelling instead of treating them as real freight.

## Figure 7 · RQ1 Countries and entry points

- Origin countries: the top 12 countries hold 78% of FOB. Freight burden ranges from 2.0% for France and 3.3% for Mexico to 7.3% for South Korea and 8.2% for Argentina, a fourfold gap. China holds 21% of FOB at a 6.8% burden, above the overall 5.4%; the United States holds 26% at 4.7%.
- Entry points: the top 10 hold 99% of FOB. The Pacific port of Buenaventura is at 7.1%, the Caribbean ports of Cartagena at 5.1% and Santa Marta at 3.8%; inland Bogotá (mostly air cargo) is at 3.9%.
- Limits of interpretation: these differences mix product composition and transport mode (for example, Far East cargo is mostly maritime and heavy), so they cannot be read as one route being more expensive. What they support is that benchmarks must be grouped by country and entry point.

## Figure 8 · RQ3 Channel record support

- Grouping by origin country × entry point × transport mode × year gives 25,641 channel-years, with a median of only 18 records.
- 56% of channel-years have fewer than 30 records, but they hold only 0.2% of records and 0.9% of FOB. Channels with more than 1,000 records are only 12% of channel-years, yet they cover 95% of records.
- Implication: review thresholds can be estimated per channel for large channels, which covers almost all records. Small channels must fall back to coarser groups such as HS2 × transport mode, and the review list should state which grouping level was used.

## Notes

- Road in the figures is VIATRANS=3. Spot checks show VIATRANS=3 records mostly go to Bogotá and are mostly dispatched from China and the United States, so the code more likely records the last leg to the customs office rather than the international leg. This needs to be confirmed against the DANE data dictionary.
- The summary tables behind each figure (`fig6_binned_quantiles.csv`, `fig7_*.csv`, `fig8_bucket_shares.csv`, `supplementary_stats.csv`) are in the same folder; `country_check.csv` is the evidence used to verify country codes against exporter cities.
