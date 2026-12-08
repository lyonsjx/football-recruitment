# Reproduce the submitted results

The submission has one primary baseline: **728 flagged players**, produced by the published fresh KMeans fit. The report, cluster descriptions, figures, league comparisons and prospect examples all use this baseline. Eve's original **726-player** list is a historical comparison only.

For the complete one-command marking rehearsal, including all figures and the editable report, use [MARKING.md](../../MARKING.md).

## Start here

Download `football-submission-v2.zip` from the [submission release](https://github.com/lyonsjx/football-recruitment/releases/tag/ds8003-submission-v2). Extract it into a **new directory**, never over group code. The bundle contains course infrastructure/code, fitted models, both baseline-comparison runs, historical comparison data, final report and all 25 figures. The raw CSV remains a separate input under the repository’s existing data-sharing policy. Place the supplied unchanged `new-players-data-full.csv` in `data/raw/`, or obtain the reviewed snapshot using `data/README.md`. Its required SHA-256 is `576bf5dd7a178ae285f2ee6167a1fe2cebf58a36312e07c08d6cd63a812874b7`. Model binaries and bulk run data are excluded from Git history.

On the already configured project computer, reuse the existing Docker image, HDFS services and network. No installation or rebuild is needed. On a new computer, follow the root README's prerequisites and Docker image/HDFS setup. The reproduction runner creates its own tables; it does not require the broader group player table to exist. It verifies that an existing group table stays unchanged, or that an absent one remains absent.

On a new computer, from the extracted repository root, build the two images and start HDFS once (Python 3 is also required on the host):

```bash
docker build -t football-recruitment-spark:3.5.9 infra
bash infra/stack.sh build spark
bash infra/stack.sh up -d --wait --wait-timeout 180 namenode datanode
```

The full group-table import is optional for this analysis. Create `data/raw/` if needed and place the unchanged source CSV there. Use `--allow-runtime-change` on the reproduction command below after building a new image.

From the extracted repository root, reproduce the published model's predictions and all downstream analysis:

```bash
python3 reproduction/eve/run.py data/raw/new-players-data-full.csv \
  --run-id professor_reproduce --mode reproduce
```

This reads the raw CSV, recalculates cleaning and centered features, loads the published fitted scalers and KMeans models, reevaluates silhouette scores, and reruns valuation, leagues, age regression and the GraphFrames replacement analysis. It **does not load Eve's supplied assignments or copy an output shortlist**.

For a newly built image with the pinned library versions, add `--allow-runtime-change`. Its actual image ID is recorded; Spark 3.5.9, Iceberg 1.11.0, GraphFrames 0.12.2 and Java 17 are checked. Version agreement alone is not accepted as proof: the output comparison must still pass. Execution uses Spark `local[2]`, fixed input ordering/partitions, and the existing HDFS 3.4.3 services. A different machine's runtime has not been tested in advance.

To independently **refit** the models from the raw CSV, omit the mode (the default is now `train`):

```bash
python3 reproduction/eve/run.py data/raw/new-players-data-full.csv \
  --run-id professor_refit
```

Run one job at a time and use a new run ID each time. The runner refuses existing local/HDFS output locations. The fit records seed 42, one sorted partition per position group, all candidate k = 2–8 models, and the constrained selection over k = 3–8. It saves fitted artifacts and reloads them in a separate Spark job.

## What counts as a successful reproduction

Both commands automatically check `submission/baseline.json` after all stages. The check compares **36 complete CSV tables**, ignoring row and column ordering but requiring exact exported values. It includes every cluster assignment, both full valuation tables, profile/league/age summaries, graph statistics, all replacement candidates and recommendations. Truncated example lists are documented exclusions, not used as shortlist identity tests.

Expected results:

| Measure | Submission |
| --- | ---: |
| Raw rows / columns | 18,773 / 74 |
| Duplicate copies removed | 33 |
| Cleaned outfield players | 16,557 |
| Eligible baseline peers | 16,229 |
| Baseline flags | 728 (4.49%) |
| Shared Version A/B eligibility | 13,868 |
| Version A / B / both flags in that cohort | 562 / 565 / 317 |
| Graph players / directed edges | 8,730 / 174,600 |

The exact flagged-ID SHA-256 is:

```text
cdb460ba5e403ee471b04c01aca4ac46e18a81e762550517d82eeefe2c42daa7
```

Success prints `status: pass`, `tables_checked: 36`, and `exact_flagged_ids_match: true`. The result is retained in `runs/<run-id>/evidence/submission_check.json`. A mismatch exits with an error and marks the run `baseline_mismatch`; it never changes flags to hit a target count. A negative test swapping one flagged and one unflagged player while keeping 728 total was correctly rejected.

The completed `submission_train` and `submission_replay` runs independently matched all 36 tables and all flagged IDs in the recorded runtime. This validates this submission; it does not recover Eve's missing original fitted models or guarantee new versions/hardware without checking them.

## Historical comparison and presentation files

`--mode reference` explicitly replays Eve's archived assignments for the 726-player comparison. The two lists share 571 players. Do not mix historical cluster labels, counts, tier comparisons or prospect examples with the 728-player submission. The archived 15-table reference audit remains preserved as evidence for that historical branch.

The revised report and gallery are in `reports/final/`. The DOCX specifies Calibri 12 and 1.5 spacing; the PDF preview uses Carlito substitution. The reporting builders are documented in `reporting/README.md`. Tardu Akinci and Gadmar Belamide are responsible for joint presentation preparation and delivery.
