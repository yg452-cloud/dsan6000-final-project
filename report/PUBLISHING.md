# Publication and submission

The required deliverable is an instructor-accessible Quarto Manuscript on
GitHub Pages with a readily accessible PDF. Publishing is a separate step from
pushing the report source. Nothing in this directory automatically publishes a
push or pull request.

## Before publication

- Complete the article and remove guidance, owner labels, and placeholders,
  including `[INSERT PROCESSED S3 URI]`; the abstract belongs in the YAML header.
- Integrate the final result files and confirm the cited versions.
- Verify references, figure/table cross-references, captions, and alternative text.
- Render both HTML and PDF; inspect PDF page breaks and table widths.
- Confirm that repository evidence links are accessible to the instructors.
- Do not publish credentials, raw records, or unreviewed historical screenshots.

## Current readiness

The manuscript is configured for English HTML and Typst PDF output. Both formats
render locally, and the HTML exposes the PDF in Other Formats. Python source is
hidden by default; failed computations stop rendering. Generated files are
ignored by Git. Publication is manual: no push-triggered workflow is enabled.
GitHub Pages availability, repository permissions, and the final public URL
have not yet been verified.

## Publish from the local machine

Use Quarto's GitHub Pages publisher after the final source is committed and
pushed. This action publishes the report; do not run it for an unfinished draft.
Run from the repository root:

```bash
quarto render report
quarto publish gh-pages report --no-render
```

The publisher uploads the complete rendered output to the `gh-pages` branch.
Do not upload only `index.html`: the PDF and supporting assets are also required.
The `.nojekyll` resource is copied to the output root by `_quarto.yml`.

In the repository's **Settings → Pages**, select **Deploy from a branch** and
`gh-pages` / `(root)` if this is not already configured. GitHub Pages must be
available for the repository's visibility and account plan. Do not change
repository visibility merely to enable hosting without a team decision.

Expected URL, subject to successful Pages configuration:

<https://yg452-cloud.github.io/dsan6000-final-project/>

## Verify the deployed deliverable

1. Open the public report URL without relying on the author's login.
2. Check that the full article, figures, tables, and references are readable.
3. Open **Other Formats → PDF** and verify the complete PDF loads.
4. Check code, result, and reproduction links; private repository links require
   the instructors to have access even when the report page is public.
5. Submit the verified report URL to Canvas, not the repository URL or a local file.

## Official guidance

- [Course final-project requirements](https://jjacobs.me/dsan6000/final-project/)
- [Quarto GitHub Pages publishing](https://quarto.org/docs/publishing/github-pages.html)
- [Quarto Manuscripts](https://quarto.org/docs/manuscripts/)
