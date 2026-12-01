# Historical correction methods and runs

**Submission update:** This document describes the earlier archived-assignment correction. The active report now uses the 728-player fresh-fit submission. Follow [SUBMISSION.md](SUBMISSION.md) for current commands, saved-model reproduction and mandatory exact-output checks. In particular, the runner now defaults to training; add `--mode reference` to reproduce the historical 726-player branch described below.

This is a separate, runnable correction package. The supplied ZIP, previous audit evidence, private group repository, and `football.recruitment.players` remain unchanged.

## What changed

1. **Exact currency parsing.** `scripts/money.py` uses Spark decimal arithmetic and integer multipliers. A source value of `€4.1M` becomes exactly `4100000`. Cleaning rejects unrecognized or fractional-euro amounts instead of silently truncating or dropping them. Eleven parser checks run before data processing.
2. **Explicit reference replay.** The default run verifies the raw CSV and reference hashes, verifies a one-to-one match of player IDs, and joins Eve's supplied archetype assignments. It recomputes cleaning, centered/scaled features, peer valuations, league tiers, age regression, graph analysis, and recommendations. It does not present those assignments as newly fitted KMeans output.
3. **Traceable fresh training.** `--mode train` fixes input ordering and uses one partition per position group, makes KMeans parameters explicit, and saves every fitted scaler and candidate KMeans model. A separate Spark job reloads the saved models and checks every assignment. A fresh fit establishes a new baseline; there is no target of 726 flags. Fixed settings support repeatability in the verified runtime, not guaranteed bitwise identity across different Spark or library versions.
4. **Consistent sensitivity calculations.** Threshold tests now use the unrounded price/peer-median ratio, just like the primary undervalued flag. Display rounding remains three decimal places. Graph top-20 ties use destination player ID for a stable ordering.
5. **Protected run locations and evidence.** A new run ID is required. Existing local or HDFS run locations are refused. Data, outputs, models, logs, runtime settings, source hashes, and Iceberg snapshots are retained. Diffs against the archived scripts are in `patches/`.

## Run with the existing course environment

No installation, Docker build, or group-code update is needed on the verified Mac/Linux computer. The existing football HDFS containers and `football-recruitment_default` network must be running. The runner requires the existing, verified `football-recruitment-lakehouse:3.5.9` image and checks its image ID. `spark-defaults.conf` is a copy of the existing configuration, not a modification to it. The runner permits one active package run at a time: concurrent training and graph jobs exhausted this computer's Docker memory during validation.

From this folder, supply the unchanged raw CSV extracted from the actual ZIP:

```bash
python3 run.py "/absolute/path/to/final/data/new-players-data-full.csv" --run-id my_reference_run
python3 audit_fixed.py "/absolute/path/to/final/data/new-players-data-full.csv" --run-id my_reference_run
```

The first command executes the course pipeline. The second is an independent local Python audit of exact money values, every peer count/median/flag, and the reported comparison tables. It requires no third-party Python libraries. Keep the two evidence types distinct.

For a new KMeans fit:

```bash
python3 run.py "/absolute/path/to/final/data/new-players-data-full.csv" --run-id my_training_run --mode train
```

For a faster training/reproducibility check through valuation, append `--through step4`. For feature/model checks only, use `--through step3`. These shortened runs do not execute the graph or age analysis. Use a unique ID for each run. Do not edit or reuse a completed run folder. A failed run retains its logs; inspect the error and start a new ID after correcting the cause.

Outputs appear in `runs/<run-id>/tables`, models in `runs/<run-id>/models`, and execution evidence in `runs/<run-id>/evidence`. Iceberg tables live under `hdfs://namenode:8020/football/corrected_reproduction/<run-id>/warehouse`. The catalog name `fc.run` resolves to that run's own warehouse. The original group catalog is read only for before/after checks.

The completed full correction run is `reference_verified`. Its independent audit found 54 corrected player values (+€1 each) and 36 corrected baseline peer medians, with zero changes to the 726 flagged players. All 15 compared output tables matched the original at the exported precision (numeric tolerance 1e-10), including league comparisons, regression, graph statistics, candidates, and follow-up recommendations. The earlier `reference_fixed` directory is retained as a failed-attempt log: Docker reported an out-of-memory event during concurrent graph/training work. Do not use that incomplete attempt as the final output.

To compare two fresh training runs that both completed through step 4:

```bash
python3 compare_training.py FIRST_RUN_ID SECOND_RUN_ID
```

This checks identical input/runtime hashes, every player assignment, and every exported valuation field by player ID. It does not require CSV row order to match. Do not compare a reference replay with a fresh-training run as a repeatability test; they deliberately use different assignment sources.

The included `training_fixed` and `training_repeat` runs passed this check: all 16,557 assignments and valuation rows matched across two independent fits, with 728 flags in each. Each run also reloaded its saved models and reproduced every assignment. Both were deliberately limited to step 4; the completed full graph/age validation is `reference_verified`. The 728-player fresh-training cohort is a separate baseline from the 726-player archived-assignment cohort.

## Correct wording for the project

“The dataset contained 18,773 rows. Removing 33 exact duplicate copies and applying the documented league, position, value, and completeness rules left 16,557 outfield players. Using the archived archetype assignments, 726 of 16,205 players with at least 10 peers were flagged as undervalued (4.48%, approximately 4.5%). The flag uses a value below 75% of the peer median, with peers in the same archetype and within two years of age and two overall-rating points, excluding the player themself.”

“We evaluated k = 2–8 and selected k = 3 as the best-scoring choice within the permitted range of 3–8 for each position group in the archived analysis. k = 2 scored higher and was excluded to retain at least three archetypes. Accordingly, k = 3 was a constrained modeling choice, not the unrestricted silhouette optimum.”

“The age model regresses log value on overall rating, potential, age, age squared, and league average rating. Its estimated age association varies with age; a one-year contrast is `100 × (exp(β_age + β_age² × (2 × age + 1)) − 1)`. This is an association in one data snapshot, not an observed future sale price or a causal estimate.”

“Graph analysis includes 8,730 players rated at least 65 from leagues represented by at least eight clubs. Edges join players in the same position group, selecting the 20 closest standardized style vectors among targets rated from eight points below to two points above the source. Replacement recommendations also apply the stated budget, age, league-tier, and overall-rating constraints.”

“The saved assignments reproduce the original reported cohort. An independent fresh KMeans fit can change peer membership and flags. The archive did not contain the original fitted KMeans or scaler artifacts, and the cause of the earlier fresh-fit discrepancy has not been isolated. We retain the supplied assignments as the reference and archive new fitted models separately.”

## Course tools and limits

The verified runs use actual Spark 3.5.9, HDFS, Iceberg 1.11.0, and GraphFrames 0.12.2. Spark executes locally with two execution threads inside the existing course image; HDFS services run in separate containers. This is actual tool execution, not proof of performance on a multi-worker distributed Spark cluster. No distributed scalability claim is made.

Runtime adaptations retain the earlier successful audit fixes: adaptive query execution is disabled, GraphFrames connected components uses its GraphX algorithm, and intermediate graph results are materialized to avoid the observed stalled query. These changes appear in the diffs. The reference CSVs remain original evidence; their old currency fields are not silently edited.

League tiers use the original rounded league means and NTILE rule; partial leagues have fewer than eight represented clubs. Peer medians retain Spark's `PERCENTILE_APPROX(..., 0.5)` rule. This package does not replace those methods with different medians or change the league-quality definition. Frozen assignment replay applies only to the hash-verified dataset. New players or another snapshot require an explicitly reviewed new training run and source baseline.
