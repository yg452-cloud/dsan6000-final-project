# Report figure inventory

The current report regenerates these figures from the November 29–30, 2026
result CSVs. PNG versions are embedded in the manuscript; SVG versions can be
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
