# DS8003 recruitment submission

**Use the 728-player fresh-fit baseline for the submitted report.** The primary figures, cluster labels, valuation counts, league comparisons and prospect examples all come from that same fit. Eve's 726-player result is retained only as a historical comparison.

Start with the [professor reproduction guide](SUBMISSION.md). The default runner now fits the submission from raw data. The explicit `--mode reproduce` route loads published fitted scalers/KMeans models and recomputes the analysis from raw data; it does not reuse Eve's assignments. Both routes automatically verify 36 complete result tables and the exact flagged player IDs. A mismatch fails the run instead of silently accepting a nearby count.

- [Final report and 25-figure gallery](../../reports/final/README.md)
- [Submission bundle with models, evidence and input instructions](https://github.com/lyonsjx/football-recruitment/releases/tag/ds8003-submission-v2)
- [Published result and model hashes](submission/baseline.json)
- [Figure and report builders](reporting/README.md)
- [Earlier correction methodology and historical checks](METHODS_AND_RUNS.md)
- [Preserved historical release](https://github.com/lyonsjx/football-recruitment/releases/tag/eve-reproduction-2026-11-30)

The source still has 18,773 rows and 74 columns; 33 exact duplicate copies and the documented filters leave 16,557 outfield players. The submission has 16,229 eligible players, 728 flags, 8,730 graph players and 174,600 directed edges. All course stages execute in Spark, HDFS, Iceberg and GraphFrames; Spark runs as local[2]. Local Matplotlib only renders exported results.

The broader group's code and 18,740-player Iceberg table are preserved. Source identity, published model checksums, explicit run locations, runtime records and output checks prevent accidental mixing of baselines. New runtime images can be recorded with `--allow-runtime-change` but still must pass the pinned-library checks and exact output comparison. The original fitted model files were absent, so the historical 726-player list is not the expected fresh-fit result.

The prior restore helper and `release_assets.json` continue to refer to the unchanged historical correction bundle. For the current submission, extract the new standalone bundle into a new directory and follow `SUBMISSION.md`.
