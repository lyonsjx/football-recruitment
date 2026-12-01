# Submission report reproduction

The primary report now uses `report_training`, the published 728-player fresh-fit baseline. Read [SUBMISSION.md](../SUBMISSION.md) for professor commands and exact-result verification. The default figure run is `--primary-run report_training`; `report_reference` is used only for labeled historical comparisons. The independently executed `submission_train` and `submission_replay` checks must each match all 36 complete baseline tables and exact flagged IDs.

The earlier report based primarily on archived assignments is superseded. The revised files are in `reports/final/` and the [submission release](https://github.com/lyonsjx/football-recruitment/releases/tag/ds8003-marking-v1).

## Execution and evidence

Both `report_reference` and `report_training` completed all ten stages using the existing Spark 3.5.9, HDFS 3.4.3, Iceberg 1.11.0 and GraphFrames 0.12.2 runtime. Spark runs as `local[2]`; this is actual course-tool execution on a local development stack. Plotting and document layout are separate local presentation steps.

The reference run replays Eve's archived cluster assignments, then recalculates the downstream analysis. The training run fits new models. Reference flags: 726; fresh flags: 728; common flags: 571. Repeated new fits reproduce every assignment and valuation row; missing original fitted models prevent claiming exact recovery of Eve's original fit.

`football-marking-check-v1.zip` is the current standalone package: infrastructure, reproduction code, published models, the primary and historical runs, both new validation runs, logs, report and figures. The raw CSV is a separate, checksum-verified input. Extract it into a new directory. Its file manifest records every included checksum. The older `football-report-run-evidence.zip` and `football-project-fixes.zip` remain unchanged historical evidence and are superseded for the current submission.

## Regenerate outputs

Use the existing project environment and a new run ID for a new computation. The completed release runs can be used directly for plotting without starting Spark.

```bash
python3 reproduction/eve/run.py data/raw/new-players-data-full.csv --run-id another_reference --mode reference
python3 reproduction/eve/audit_fixed.py data/raw/new-players-data-full.csv --run-id another_reference
python3 reproduction/eve/run.py data/raw/new-players-data-full.csv --run-id another_training --mode train
python3 reproduction/eve/reporting/export_report_evidence.py --run-id another_training
```

Run these sequentially. The runner locks prevent overlapping jobs and preserve existing outputs. The extra Spark export adds exact 74-column statistics, full-precision regression coefficients/predictions, graph degrees, schemas, and the regression model; it refuses an existing report-statistics export.

Figure generation requires NumPy, pandas and Matplotlib. The delivered figures used NumPy 2.3.5, pandas 2.2.3 and Matplotlib 3.11.2 in an existing environment. No model fitting happens in the plotting script.

```bash
python3 reproduction/eve/reporting/generate_figures.py \
  --primary-run report_training --reference-run report_reference --training-run report_training \
  --output reports/final
```

An optional `--font /path/to/Carlito-Regular.ttf` selects the font used in the delivered figures; otherwise Matplotlib uses DejaVu Sans. Figure captions and input CSV checksums are recorded in `figure_manifest.json`. Plot titles and report prose describe the validated baseline; reassess those statements after changes to the method or source snapshot.

For the full independent checking workflow, use [MARKING.md](../../../MARKING.md). Install the pinned reporting packages in a normal Python 3.12 virtual environment. The report builder now inserts native Word footnotes itself and has no Codex helper dependency.

```bash
.venv-report/bin/python reproduction/eve/reporting/build_report.py \
  --output reports/final --team reproduction/eve/reporting/team.json
```

The complete checker writes new reports under `checks/` and preserves the submitted report. The direct builder command above is for deliberately rebuilding `reports/final/` after reviewing changes.

Render the DOCX to PDF with Word or LibreOffice, then inspect pagination before submission. The DOCX specifies Calibri 12 and 1.5 spacing. The supplied 19-page PDF was rendered with LibreOffice using Carlito, a font substitution because Calibri was unavailable. Charts are separate figure artwork. The report contains nine figures; the gallery supplies all 25 as PNG, vector PDF and SVG.

With the supplied evidence files alongside the report, verify package structure, fonts, native notes, links, complete course-tool runs, model reloads and comparison results:

```bash
python3 reproduction/eve/reporting/verify_report.py reports/final
```

This check requires `python-docx`, `lxml` and `pypdf`. It verifies the known baseline, not arbitrary new results. Visual inspection remains necessary after layout edits. Team contributions are recorded in `team.json`; Tardu Akinci and Gadmar Belamide's presentation duties are explicitly planned.
