# Reproduce and check the submission

This check independently refits the models from the raw CSV, then runs the published fitted models against the raw CSV. Both must reproduce all 36 complete baseline tables and the exact same 728 flagged player IDs. It also recomputes four additional report tables, regenerates all 25 figures, compares every report metric, and rebuilds the editable Word report. A mismatch fails the check and retains the evidence.

For individual stage commands and rebuilding from saved results, use the [reporting guide](reproduction/eve/reporting/README.md). The automated check below is optional.

## From an already prepared submission folder

Docker must be running. From the extracted submission folder in Terminal:

```bash
.venv-report/bin/python reproduce.py
```

Every invocation creates new run names and a new folder under `checks/`. Leave Terminal open; prior full analysis runs took several minutes each, with two full runs plus the figure/report stages in this check. The command prints progress and paths to detailed logs. Run one check at a time.

Successful completion prints:

```text
PASS: both full runs match all 36 baseline tables and the exact 728 flagged IDs.
PASS: four additional report tables and every report metric match exactly.
```

Open the printed `checks/<run>/report/figure_gallery.html` to inspect the figures, and the Word report beside it. `checks/<run>/check_result.json` records pass/fail, actual and expected table hashes, environments and metric differences. Full player tables and logs are under `reproduction/eve/runs/<run>_train/` and `<run>_replay/`.

To check prerequisites without running analysis:

```bash
.venv-report/bin/python reproduce.py --check-only
```

If HDFS is stopped, start the existing services once:

```bash
bash infra/stack.sh up -d --wait --wait-timeout 180 namenode datanode
```

## From a new download / another computer

1. Download `football-submission-v2.zip` from the [marking release](https://github.com/lyonsjx/football-recruitment/releases/tag/ds8003-submission-v2) and extract it into a new folder. Git alone excludes models and bulk comparison data; the bundle is required. The repository and release are publicly accessible.
2. Put the original CSV in `data/raw/new-players-data-full.csv`. Required SHA-256: `576bf5dd7a178ae285f2ee6167a1fe2cebf58a36312e07c08d6cd63a812874b7`.
3. Install Python 3.12 and Docker with Compose. Create a normal project environment (no Codex installation required):

```bash
python3.12 -m venv .venv-report
.venv-report/bin/python -m pip install -r reproduction/eve/reporting/requirements.txt
```

4. Build and start the course stack once, following the root README. Existing verified installations can reuse their images and HDFS services:

```bash
docker build -t football-recruitment-spark:3.5.9 infra
bash infra/stack.sh build spark
bash infra/stack.sh up -d --wait --wait-timeout 180 namenode datanode
```

5. A newly built Docker image can have a different image ID. Explicitly permit that while still requiring the pinned library versions and exact output agreement:

```bash
.venv-report/bin/python reproduce.py --allow-runtime-change
```

The full group-table import is not a prerequisite. Each run writes a new isolated HDFS location. Existing group code, tables and earlier results are preserved. The optional historical comparison reads supplied archived tables and is kept in the separate supporting notes; those assignments are not used to train or score the submission models.

## What a pass proves

A pass requires exact exported analytical values and flagged membership, with CSV row/column order ignored. It does not only compare counts. Four extra report tables are compared exactly, including full-precision regression predictions; every generated analysis-summary value is compared exactly except the intentionally new run names. No values or thresholds are adjusted to pass.

Figure appearance and Word/PDF file bytes are not numerical results. Chart fonts can differ between computers. The Word document uses Calibri 12 and 1.5 spacing; export it in Word and check the 20-page limit. The supplied PDF preview is a separate previously reviewed artifact. This command generates a new DOCX, not a PDF or a guarantee of identical pagination.

The rehearsal on James’s machine reuses its installed, verified Docker image and HDFS services. It tests a fresh extraction and newly computed results without relying on previous analysis tables, but does not claim that a new Docker build or different hardware has been tested. Those environments must pass the same checks.

If a check fails, keep its folder and logs. Do not edit the expected baseline, remove failed rows, tune thresholds to reach 728, or describe the run as reproduced. Investigate the reported mismatch before submission.
