# Rebuild the final report from a completed run

The report presents the group's current fitted analysis: 728 flagged players among
16,229 eligible players. Historical comparisons are retained separately in
`supporting_notes.html`; the main report uses the current results throughout.

## Run one stage at a time

The analysis stages, in order, are `prepare_input.py`, `step2_clean_iceberg.py`,
`step3_archetypes.py`, `step4_undervalued.py`, `step5_league_strength.py`,
`step6_age_potential.py`, `step7_replacements.py`, `step7b_followup.py`,
`verify_models.py`, and `final_verify.py`, all under `reproduction/eve/scripts`.
Run each to completion before starting the next. For the reporting stage, the same
Docker/Spark invocation runs `/verify/reporting/spark_report_audit.py`.

This guide assumes those stages have completed for `$EVE_RUN_ID`, the HDFS services
are running, and the existing `football-recruitment-lakehouse:3.5.9` image is available.
Do not rerun completed stages in the same run directory: they preserve existing models.
A complete stage command example is:

```bash
docker run --rm \
  --network football-recruitment_default \
  -e SPARK_LOCAL_IP=127.0.0.1 \
  -e EVE_RUN_ID="$EVE_RUN_ID" \
  -e EVE_MODE=train \
  -v "$PWD/reproduction/eve:/verify" \
  -v "$PWD/data/raw/new-players-data-full.csv:/input/source.csv:ro" \
  -v "$PWD/reproduction/eve/spark-defaults.conf:/opt/spark/conf/spark-defaults.conf:ro" \
  --entrypoint /opt/spark/bin/spark-submit \
  football-recruitment-lakehouse:3.5.9 \
  --driver-memory 3g /verify/reporting/spark_report_audit.py
```

The report-statistics stage exports column statistics, regression predictions and
full-precision coefficients, age effects, and graph degrees from the run's actual
Spark/Iceberg results. It saves the age-regression model and should run only once.
It does not require the orchestration runner's `run.json` file.

## Figures

Use the existing Python 3.12 reporting environment. If needed, create it with
`python3.12 -m venv .venv-report`, then install
`reproduction/eve/reporting/requirements.txt` with its Python interpreter.

The historical files used only for annotations/comparisons are:
`reference/tables/step1_column_audit.csv`, `reference/tables/step3_k_selection.csv`,
and `runs/report_reference/tables/step4_valuation.csv`. The last two support the
separate historical notes and do not supply the report's main results.

Run this command from the repository root after the report-statistics stage:

```bash
.venv-report/bin/python reproduction/eve/reporting/generate_figures.py \
  --primary-run "$EVE_RUN_ID" \
  --training-run "$EVE_RUN_ID" \
  --reference-run report_reference \
  --output "reports/${EVE_RUN_ID}_final"
```

The script renders 25 figures in PNG/PDF/SVG. The main gallery contains 23 current
analysis figures, and two historical comparison figures appear in the supporting
notes. The report embeds eight figures. The main silhouette plot contains only
the current run. Optional `--font /path/to/Carlito-Regular.ttf` changes chart
fonts; the portable default is DejaVu Sans.

## Word report

```bash
.venv-report/bin/python reproduction/eve/reporting/build_report.py \
  --output "reports/${EVE_RUN_ID}_final" \
  --team reproduction/eve/reporting/team.json
```

Before building, the script compares all 36 saved analysis tables and the exact
flagged player IDs with `submission/baseline.json`. It also checks the recorded
source checksum and saved-model reload evidence. A mismatch stops the build;
it does not change any results. This read-only check supports manually executed
runs and does not require `evidence/run.json` or rerun Spark.

Outputs include the Word report, its Markdown text, `report_validation.json`, and
copies of the run's key execution evidence. The methods and interpretations are
written for this validated baseline; changes to the input data or method require
reviewing the report as well as its numbers. Contributions are maintained in
`team.json`; presentation work is described as responsibility, not completion.

The report includes six code excerpts with explanations: HDFS upload, Iceberg
table creation, the Spark peer join, GraphFrames search and candidate filters,
feature preparation and KMeans fitting, and the unrounded valuation flag. The
three analysis examples identify their source scripts and any omitted steps or
substituted constants. The reviewed report is 20 pages.

Export the Word report to PDF and inspect every page before submission. The
report uses Calibri 12 and 1.5 line spacing, with a maximum of 20 pages. A renderer
without Calibri may substitute Carlito, so Word's final pagination should also be
checked. The report builder has no dependency on Codex or its bundled libraries.

After placing the PDF alongside the DOCX:

```bash
.venv-report/bin/python reproduction/eve/reporting/verify_report.py \
  "reports/${EVE_RUN_ID}_final"
```

The checker validates the report package and recorded evidence. It does not replace
visual review or execute the analysis. Older release archives remain historical
versions. The [current submission release](https://github.com/lyonsjx/football-recruitment/releases/tag/ds8003-submission-v2) includes this reporting code, the reviewed report, and the complete saved run `james_20261201_184655`.

To regenerate figures and Word text from those saved results without running Spark,
set `export EVE_RUN_ID=james_20261201_184655` after extracting the full ZIP, then run
the Figures and Word report commands above. Use a new output folder to preserve the
submitted files. Numerical results must match; document bytes and pagination can
vary with fonts and the Word/PDF renderer.
