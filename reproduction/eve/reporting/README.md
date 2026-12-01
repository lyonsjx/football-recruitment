# Final report reproduction

The completed report and 25 figures are in [`reports/final`](../../../reports/final/README.md). The private [release](https://github.com/lyonsjx/football-recruitment/releases/tag/eve-reproduction-2026-11-30) also supplies `football-final-report.zip` and `football-report-run-evidence.zip`.

## Execution and evidence

Both `report_reference` and `report_training` completed all ten stages using the existing Spark 3.5.9, HDFS 3.4.3, Iceberg 1.11.0 and GraphFrames 0.12.2 runtime. Spark runs as `local[2]`; this is actual course-tool execution on a local development stack. Plotting and document layout are separate local presentation steps.

The reference run replays Eve's archived cluster assignments, then recalculates the downstream analysis. The training run fits new models. Reference flags: 726; fresh flags: 728; common flags: 571. Repeated new fits reproduce every assignment and valuation row; missing original fitted models prevent claiming exact recovery of Eve's original fit.

`football-report-run-evidence.zip` is a standalone copy of the reproduction code, reference tables, both complete report runs, logs and saved models. Extract it into a new directory. It excludes the separately obtained raw CSV and HDFS service volumes. Do not extract it over group source or an existing checkout. Its file manifest records every included checksum. The older `football-project-fixes.zip` remains unchanged historical evidence of the correction and repeatability runs.

## Regenerate outputs

Use the existing project environment and a new run ID for a new computation. The completed release runs can be used directly for plotting without starting Spark.

```bash
python3 reproduction/eve/run.py data/raw/new-players-data-full.csv --run-id another_reference
python3 reproduction/eve/audit_fixed.py data/raw/new-players-data-full.csv --run-id another_reference
python3 reproduction/eve/run.py data/raw/new-players-data-full.csv --run-id another_training --mode train
python3 reproduction/eve/reporting/export_report_evidence.py --run-id another_reference
```

Run these sequentially. The runner locks prevent overlapping jobs and preserve existing outputs. The extra Spark export adds exact 74-column statistics, full-precision regression coefficients/predictions, graph degrees, schemas, and the regression model; it refuses an existing report-statistics export.

Figure generation requires NumPy, pandas and Matplotlib. The delivered figures used NumPy 2.3.5, pandas 2.2.3 and Matplotlib 3.11.2 in an existing environment. No model fitting happens in the plotting script.

```bash
python3 reproduction/eve/reporting/generate_figures.py \
  --reference-run report_reference --training-run report_training \
  --output reports/final
```

An optional `--font /path/to/Carlito-Regular.ttf` selects the font used in the delivered figures; otherwise Matplotlib uses DejaVu Sans. Figure captions and input CSV checksums are recorded in `figure_manifest.json`. Plot titles and report prose describe the validated baseline; reassess those statements after changes to the method or source snapshot.

The editable report builder requires `python-docx` and the Codex document runtime's `scripts/insert_note.py` helper for native footnotes. Set `DOCUMENT_SKILL_DIR` to that installed document-tool directory. This document-formatting dependency is separate from the portable analysis and figure scripts. The supplied DOCX can also be edited directly in Word without running the builder.

```bash
python3 reproduction/eve/reporting/build_report.py \
  --output reports/final --team reproduction/eve/reporting/team.json \
  --document-skill "$DOCUMENT_SKILL_DIR"
```

Render the DOCX to PDF with Word or LibreOffice, then inspect pagination before submission. The DOCX specifies Calibri 12 and 1.5 spacing. The supplied 19-page PDF was rendered with LibreOffice using Carlito, a font substitution because Calibri was unavailable. Charts are separate figure artwork. The report contains nine figures; the gallery supplies all 25 as PNG, vector PDF and SVG.

With the supplied evidence files alongside the report, verify package structure, fonts, native notes, links, complete course-tool runs, model reloads and comparison results:

```bash
python3 reproduction/eve/reporting/verify_report.py reports/final
```

This check requires `python-docx`, `lxml` and `pypdf`. It verifies the known baseline, not arbitrary new results. Visual inspection remains necessary after layout edits. Team contributions are recorded in `team.json`; Tardu Akinci and Gadmar Belamide's presentation duties are explicitly planned.
