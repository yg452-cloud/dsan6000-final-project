# Report figure inventory

The earlier manuscript generated these figures from the November 29–30, 2026
result CSVs. The current writing framework does not regenerate figures; authors
must embed verified figures or restore local plotting cells in their sections. PNG versions are embedded in the manuscript; SVG versions can be
exported without losing line or text resolution.

| Base filename | Input | Content |
|---|---|---|
| `current_burden_trend` | `results/benchmark/trend_annual.csv`, `fixed_basket.csv` | Actual freight/FOB and the 2019 fixed basket |
| `current_model_errors` | `results/modeling/errors_{validation,holdout}_overall.csv` | Baseline/logistics log MAE and RMSE |
| `current_review_months` | `results/review/review_summary_2024-01_2024-12.csv` | 2024 review counts by source month |

`cost_overview.png`, `comparable_groups.png` and `review_summary.png` are older
dashboard screenshots using the then-published snapshot. `review_list_fixture.png`
illustrates test-fixture data. They are retained for history and are not
represented as screenshots of the current S3-backed application.

Current application verification is recorded in
`results/incremental/dashboard_ui_checks.json`. It verifies page execution and
data reads on the server; browser access still requires port forwarding from
the viewer's computer.

## Adding final figures

Use descriptive filenames, captions, alternative text, and Quarto figure IDs.
Prefer PNG for embedding across HTML and PDF; retain SVG when useful for editing.
Check the existing files against the final result version before reusing them.
The four annual-group figure pairs below are copied without modification from
the verified December 5 execution in PR #6 (commit
`7690611499fb70ec40ce3a8085b1d5ee2c3783c6`). Use the copies in this directory
for manuscript figures; the original execution artifacts remain with the results.

| Base filename | Content |
|---|---|
| `annual_groups_hs2` | Annual burden and FOB shares by product |
| `annual_groups_origin_country` | Annual burden and FOB shares by origin |
| `annual_groups_transport_mode` | Annual burden and FOB shares by transport mode |
| `annual_groups_entry_code` | Annual burden and FOB shares by entry point |

Each figure is available as PNG and SVG. Cite the local manuscript path, for
example `figures/annual_groups_hs2.png`. Result tables and execution evidence
remain under `results/annual_groups/` after PR #6 is merged. Do not copy raw
data or complete result tables into the figure directory.
