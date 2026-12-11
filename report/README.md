# Final report

This directory contains the completed Quarto manuscript source and the local
assets needed to export HTML and PDF. Publishing to GitHub Pages is a separate
step; see `PUBLISHING.md`.

## Structure

```text
report/
  index.qmd          Article, authors, abstract, figures, tables, and format-specific styles
  _quarto.yml        Manuscript project type, article path, and output directory
  references.bib     Shared bibliography
  figures/           Report figures and verified application screenshots
  requirements.txt   Python dependencies for local report computations
  PUBLISHING.md      GitHub Pages publication and submission checklist
  .nojekyll          Disable Jekyll processing in published output
  _manuscript/       Generated website and PDF (ignored by Git)
```

Results remain in the repository-level `results/` directory because the report
and application share them. Do not copy raw data, credentials, or full Parquet
files here. Rendering must not contact S3, launch Spark, or retrain models.

## References and figures

Use `@citation_key` in prose and add verified entries to `references.bib`.
Existing entries must be checked before use. See the
[figure inventory](figures/README.md) before reusing existing images.

Embed images with paths relative to `index.qmd`, for example:

```markdown
![A descriptive caption.](figures/current_burden_trend.png){#fig-burden fig-alt="Describe the principal pattern."}

See @fig-burden.
```

## Local setup

Install the Quarto CLI separately (rendering verified with version 1.8.24).
Python is required for local result tables and the workflow diagram. From the
repository root, create a report-only environment:

```bash
python3 -m venv .venv-report
.venv-report/bin/python -m pip install -r report/requirements.txt
export QUARTO_PYTHON="$PWD/.venv-report/bin/python"
```

The manuscript resolves the repository's `results/` directory from
`QUARTO_PROJECT_ROOT`, which Quarto supplies automatically. No project-package
installation, raw input files, Spark, AWS credentials, or network data reads are
needed to export the report. The committed result CSV/JSON files and images are
required. Re-running the analysis is a separate workflow documented in the
repository's pipeline and system guides.

## Render and preview

From the repository root:

```bash
quarto render report
quarto preview report --no-browser
```

Render both formats together. Expected outputs are
`report/_manuscript/index.html` and `report/_manuscript/index.pdf`, with supporting
resources. HTML and PDF use the same article; Typst generates the PDF without
requiring a separate LaTeX installation. Inspect both before publication.

## Result sources

| Content | Repository source |
|---|---|
| Data, quality, reconciliation, Spark and storage | `results/pipeline/` |
| Monthly/annual trends, pooled groups, fixed basket | `results/benchmark/` |
| Supplementary annual groups and figures | `results/annual_groups/` on `main`; report-ready images in `report/figures/` |
| Prediction evaluation | `results/modeling/` |
| Thresholds and review summaries | `results/review/` |
| Update, orchestration, and application validation | `results/incremental/` |

Record input provenance and execution dates. The main pipeline and December 5
supplementary analysis are separate runs. Historical validation records describe the corresponding analysis execution;
report rendering reads these saved results without re-running the analysis.

See [publication instructions](PUBLISHING.md) when the manuscript is ready.

## Review-result version consistency

The integrated November 29–30 run records 40,019 listings in
`results/review/review_summary_2024-01_2024-12.csv`, matching the execution audit.
`review_rate_2024.csv` preserves an earlier run's 39,995 listings. The manuscript
uses only that file's eligible scoring denominators and computes listing rates
from the integrated-run summary. Assertions check the annual denominator against
model evaluation and monthly denominators against the final benchmark series.
The earlier run's near-zero-prediction percentage is not used as a result of the
integrated run. Neither source result file is modified during rendering.
