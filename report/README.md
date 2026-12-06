# Final report

This directory contains the collaborative Quarto Manuscript source. It currently
contains writing instructions and placeholders, not a submission-ready report.

## Structure

```text
report/
  index.qmd          Article, authors, abstract, figures, and tables
  _quarto.yml        Manuscript configuration and HTML/PDF output settings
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

## Writing assignments

| Author | Assignment |
|---|---|
| Bo | Sections 1–2: introduction, data, quality, and distributed processing |
| Jing | Sections 3–4: EDA and freight burden; final integration and submission |
| Yanmin | Sections 5–6: prediction and manual review |
| Tianwei | Abstract and Sections 7–9: system, discussion, and conclusion |

Synchronize the shared branch before editing. Commit only intended changes and
resolve conflicting edits before pushing; do not force-push the shared branch.
Remove all writing instructions, owner labels, and placeholders before release.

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

Install the Quarto CLI separately (local rendering verified with version 1.8.21). A prose-only framework can render without
Python. Once Python cells are added, create a report environment from the
repository root:

```bash
python3 -m venv .venv-report
.venv-report/bin/python -m pip install -r report/requirements.txt
.venv-report/bin/python -m pip install --no-deps -e .
export QUARTO_PYTHON="$PWD/.venv-report/bin/python"
```

For local result tables, resolve paths independently of Quarto's working directory:

```python
from colombia_impo.common.config import PROJECT_ROOT
import pandas as pd

annual = pd.read_csv(PROJECT_ROOT / "results/benchmark/trend_annual.csv")
```

This imports the project path only; do not load AWS settings for report rendering.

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
| Supplementary annual groups and figures | `results/annual_groups/` after PR #6 is merged |
| Prediction evaluation | `results/modeling/` |
| Thresholds and review summaries | `results/review/` |
| Update, orchestration, and application validation | `results/incremental/` |

Record input provenance and execution dates. The main pipeline and December 5
supplementary analysis are separate runs. Historical documentation validation
records describe the earlier manuscript, not this writing framework.

See [publication instructions](PUBLISHING.md) when the manuscript is ready.
