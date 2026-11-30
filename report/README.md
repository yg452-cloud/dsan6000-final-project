# Report source and reproduction

`index.qmd` is the completed manuscript source for the November 29–30, 2026
execution in `s3://dsan6000-ts1553/colombia-impo/curated/`. It includes the
abstract, research questions, A methods/audit, B benchmarks, C prediction and
review results, D execution evidence, limitations, related work and reproduction.
The collective author is **DSAN 6000 Project Team**; replace it with the team's
confirmed names if the submission requires individual authorship.

## Inputs

Rendering reads local results only. It does not contact S3, start Spark, retrain
models or change the dashboard release.

| Report content | Source |
|---|---|
| Manifest, cleaning, flags, reconciliation, storage comparison | `results/pipeline/*.csv` and `full_clean_run.json` |
| Annual/monthly trends, group comparisons, fixed basket | `results/benchmark/*.csv` |
| Validation/holdout error tables | `results/modeling/errors_*.csv` |
| Review thresholds and monthly listing counts | `results/review/*.csv` |
| Airflow runs, worker task counts, monthly repeat and UI checks | `results/incremental/full_pipeline_run.json` |
| References | `references.bib`, with source URLs and working-paper metadata |

The report regenerates `figures/current_burden_trend`, `current_model_errors`,
and `current_review_months` as PNG and SVG. Earlier dashboard screenshots are
historical and are not used as evidence of the current live data. See
[the figure inventory](figures/README.md).

## Render

Quarto and Jupyter are additional report tools; they are not needed to run Spark,
Airflow or Streamlit. See the official [Python guide](https://quarto.org/docs/computations/python.html)
and [Typst PDF guide](https://quarto.org/docs/output-formats/typst.html).
The configured outputs are HTML and PDF through Quarto's bundled Typst engine.
On a machine with the Quarto CLI installed, prepare an
isolated report environment from the repository root:

```bash
python3 -m venv .venv-report
uv pip install --python .venv-report/bin/python -r requirements.txt
uv pip install --python .venv-report/bin/python -e . jupyter
export QUARTO_PYTHON="$PWD/.venv-report/bin/python"
quarto render report
```

The outputs are `report/_manuscript/index.html` and
`report/_manuscript/index.pdf`. The default source directory is `report/`; project
paths are resolved through the installed package. Rendering the project without
`--to` builds both configured formats together; rendering one format can clear
the other format's previous output directory.

This master has Quarto **1.11.9** installed under `data/tools/` and a separate
`.venv-report`, so regenerate both outputs from the repository root with:

```bash
export QUARTO_PYTHON="$PWD/.venv-report/bin/python"
data/tools/quarto-1.11.9/bin/quarto render report
```

If a submission requires a LaTeX-generated PDF, Quarto also supports
`quarto render report --to pdf` after installing a compatible TeX distribution;
see [the PDF prerequisites](https://quarto.org/docs/output-formats/pdf-basics.html#prerequisites).

A complete accessibility review is separate from verifying the Python
calculations. Before sharing, inspect headings, table widths, figure
captions/alternative text, references and page breaks in the rendered artifact.
The Python cells can also be executed in document order using the existing
project interpreter to validate calculations and regenerate figures. Missing
required audit outputs raise an error rather than silently publishing empty
result sections.

## Refresh after another run

Finish the relevant pipeline and refresh its local result files first. Renew
`full_pipeline_run.json` and A's quality/reconciliation audit when the underlying
data change. Re-render the report, then review the dated abstract, interpretation,
run location and any statements about particular years or groups. Regenerating
figures alone does not refresh the Spark evidence or the saved Airflow audit.

`docs/DEMO.md` covers the current cluster workflow and browser access. The
previously submitted `eda/` report remains an independent historical artifact.
