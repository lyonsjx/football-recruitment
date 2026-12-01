# Verified Eve reproduction

The corrected reference run reproduces Eve's reported baseline and replacement recommendations. It corrects 54 monetary values by €1 each without changing the 726 undervalued players. The complete pipeline ran with the existing Spark, HDFS, Iceberg, and GraphFrames stack.

| Check | Corrected reference |
| --- | ---: |
| Raw rows / columns | 18,773 / 74 |
| Exact duplicate copies removed | 33 |
| Outfield analysis population | 16,557 |
| Eligible players with at least 10 peers | 16,205 |
| Undervalued players | 726 (4.48% of eligible players) |
| Graph players / directed edges | 8,730 / 174,600 |
| Original-output comparison tables passed | 15 / 15 |

This is a separate analysis alongside the existing group pipeline. The group's broader `football.recruitment.players` table remains at 18,740 players and 97 columns. Eve's analysis applies additional outfield, league, value, and completeness filters. It also uses a different player-ID convention (slug plus date of birth); do not join the two pipelines on `player_id` without an explicit mapping.

## Files and complete downloads

The completed [19-page final report and 25-figure gallery](../../reports/final/README.md) use two newly completed full course-tool runs: `report_reference` and `report_training`. The [reporting guide](reporting/README.md) explains rebuilding figures and the report. Their 726 and 728 flags share 571 players; similar totals do not establish recovery of the original fit.

The repository contains runnable scripts, source/reference hashes, diffs against Eve's archived scripts, methodology, and aggregate validation evidence. Generated player datasets, complete logs, and saved model binaries are kept outside Git history in the private repository's [reproduction release](https://github.com/lyonsjx/football-recruitment/releases/tag/eve-reproduction-2026-11-30).

| Release asset | Purpose |
| --- | --- |
| `football-final-report.zip` | **Final report:** editable DOCX, PDF preview, 25 figures in three formats, gallery, dictionary and validation evidence |
| `football-report-run-evidence.zip` | **Complete report runs:** code, reference tables, both new full runs, models, logs and file checksums |
| `football-final-report-sha256.txt` | Checksums for the report and its run-evidence packages |
| `football-project-fixes.zip` | Preserved correction package: corrected code, all reference tables, complete outputs, fitted models, logs, and verification report |
| `football-original-verification.zip` | Audit of the actual supplied ZIP, its original scripts/results, the original fresh fit, and exact downstream assignment replay |
| `football-reproduction.zip` | **Superseded historical work:** initial reconstruction from email notes before the actual ZIP was available; not the final baseline |
| `football-reproduction-release-sha256.txt` | SHA-256 checksums for the three packages |

The earlier three packages are preserved unchanged as completed evidence. Use the final report and report-run evidence for the finished write-up. The correction package remains the input for the restore helper below. The original uploaded source ZIP is identified by its hash in `manifest.json`; the raw CSV is obtained separately using the existing [source instructions](../../data/README.md).

## Restore the full working package

Download `football-project-fixes.zip` from the private release while signed into GitHub, or use the authenticated GitHub CLI from the repository root:

```bash
gh release download eve-reproduction-2026-11-30 \
  --repo lyonsjx/football-recruitment \
  --pattern football-project-fixes.zip \
  --dir reproduction/eve/downloads

python3 reproduction/eve/restore_bundle.py \
  reproduction/eve/downloads/football-project-fixes.zip
```

The helper checks the bundle SHA-256 and every extracted file, restores only ignored `reference/` and `runs/` data, and refuses to overwrite conflicting files. Tracked scripts are not overwritten. Restoring the same verified bundle again skips identical files.

Alternatively, extract the complete package elsewhere and follow its own README. No restoration helper is needed for that standalone copy.

## Re-run the correction

Use the existing project stack after completing the [root setup](../../README.md#first-setup). On the validated computer, no rebuild or additional installation is needed:

```bash
python3 reproduction/eve/run.py data/raw/new-players-data-full.csv \
  --run-id reference_check
python3 reproduction/eve/audit_fixed.py data/raw/new-players-data-full.csv \
  --run-id reference_check
```

The first command runs the actual course tools. The second independently checks the resulting values, every peer count/median/flag, and comparison outputs in local Python. Use a new run ID each time. The runner blocks overlapping package runs and refuses existing local/HDFS run locations.

The source hash, reference hashes, and original validated Docker image ID are enforced. The host runner supports macOS/Linux (or WSL2) with Python 3.9+ and Docker. A teammate's newly built image may have a different image ID; that is a new runtime to review and record, not evidence that it is identical to the validated image. The recorded configuration uses Spark `local[2]`; these results do not establish multi-worker scalability.

## Reference assignments versus new training

Reference replay preserves Eve's supplied assignments and recomputes everything downstream. It is explicitly not a fresh reproduction of her missing fitted KMeans model.

For a new fit:

```bash
python3 reproduction/eve/run.py data/raw/new-players-data-full.csv \
  --run-id training_check --mode train --through step4
```

Fresh training fixes input order/partitions, records explicit settings, and saves the fitted scalers and every candidate model. A separate Spark job reloads the models and checks all assignments. The included `training_fixed` and `training_repeat` runs produced identical assignments and valuation rows for all 16,557 players, with **728 flags in each run**. That is a separate baseline from the 726 reference flags; no count was forced. Omit `--through step4` to run the later league, age, and graph stages for a new fit.

## Results and methodology

- [Detailed methods, corrections, and report-ready wording](METHODS_AND_RUNS.md)
- [Verification summary](verification/summary.json)
- [All 15 output comparison checks](verification/output_comparisons.json)
- [Actual course-tool execution and unchanged group table](verification/reference_course_execution.json)
- [Two independent fresh-fit comparison](verification/training_repeatability.json)
- [Saved-model reload check](verification/training_model_reload.json)
- [Asset hashes and provenance](release_assets.json)

After restoring the bundle, open `report.html` locally for the readable verification report, and inspect `runs/reference_verified/` for the completed full correction run. `runs/reference_fixed/` preserves a failed graph attempt caused by overlapping jobs exhausting Docker memory; it is not the final result. The sequential validation succeeded and the run lock prevents the same overlap within this package.

Key wording corrections: k = 3 was best among the permitted choices 3–8, while k = 2 scored higher; 4.5% refers to the eligible-player denominator; the age regression includes age squared; graph eligibility and replacement constraints must be stated. The archive lacked the original fitted model artifacts, so the original refitting discrepancy remains a documented limitation.
