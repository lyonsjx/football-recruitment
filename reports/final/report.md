# Value-Aware Football Recruitment

DS8003 Final Project Report

Eve Widdifield; James Lyons; Tardu Akinci; Gadmar Belamide

30 November 2026. Dataset snapshot: 17 July 2025.

## Abstract

This project develops an interpretable recruitment-screening workflow using player style, recorded value, age, potential, and league context. Apache Spark, HDFS, Iceberg, and GraphFrames process a 74-column player snapshot and produce five findings. Cleaning leaves 16,557 outfield players. Freshly fitted archetypes identify 728 comparatively low-valued players, but league-aware matching substantially changes the shortlist. Age and potential explain much of the recorded-value variation, while a graph of 8,730 players exposes the quality and age trade-offs in cheaper style substitutes. The published fresh model produces 728 flags, with reproducibility checked against exact player IDs and complete result tables. Eve’s historical 726-player list shares 571 players with this submission and is retained as a comparison. The workflow therefore supports transparent screening, not verified bargains, realized transfer prices, or forecasts.

## 1. Problem definition

How can a club screen for lower-cost players with comparable playing styles while accounting for age, current quality, potential, and league context? We address five questions: which style archetypes exist within broad positions; who is inexpensive relative to peers; how league matching changes that judgment; how age and potential relate to value; and which cheaper profiles can substitute for selected elite players.

Success means traceable criteria, documented data coverage, explainable candidate trade-offs, and repeatable outputs. The analysis is exploratory: there is no ground-truth bargain label or observed future transfer outcome against which to estimate recruitment accuracy.

## 2. Data source and attribute selection

The source is “EA Sports FC 25 + Real Player Data (SoFIFA Merge),” listed among the assignment’s example datasets. The reviewed CSV contains 18,773 rows and 74 columns from the 2025-07-17 snapshot. It combines game ratings with player and club metadata. Recorded euro values are dataset attributes, not verified transaction prices.

[1] Samet Öztürk, “EA Sports FC 25 + Real Player Data (SoFIFA Merge),” Kaggle, accessed November 30, 2026. (https://www.kaggle.com/datasets/sametozturkk/ea-sports-fc-25-real-player-data-sofifa-merge)

| Attribute family | Role in this analysis |
| --- | --- |
| Identity and context | player_slug, name, dob, club_name, league ID and league name support joins, age, grouping and labels. |
| Current and potential quality | overall_rating and potential describe current ability and the game’s potential rating. |
| Position and physical profile | best_position assigns DEF/MID/FWD; height_cm and weight_kg supplement style features. |
| Value | The source euro string is converted with exact decimal arithmetic to whole euros. |
| 29 skill ratings | Centered within player, then standardized within position group; used for clustering and cosine similarity. |

Forty-one source columns are used. The remaining 33 primarily cover metadata, URLs, optional traits, national-team fields, goalkeeper-specific attributes, or other variables outside the chosen model. Missing national-team fields are not a complete nationality measure. Wages, contract details, injury risk and transfer availability are not incorporated into the decision rule.

The complete 74-column dictionary supplies exact Spark distinct counts, missingness, types, and selection reasons. player_slug alone is not unique; the analysis key combines slug and date of birth. This differs from the broader group pipeline’s ID convention, so cross-pipeline joins require an explicit mapping.

## 3. Cleaning and descriptive statistics

![Spark cleaning counts and the distribution of positive outfield-player values.](figures/02_data_and_cleaning.png)

Figure 1. Spark cleaning counts and the distribution of positive outfield-player values.

| Variable | Mean | Median | Minimum | Maximum |
| --- | --- | --- | --- | --- |
| Age (years) | 25.6 | 25 | 17 | 40 |
| Overall rating | 65.8 | 66 | 47 | 91 |
| Potential rating | 71.1 | 71 | 47 | 95 |
| Value (€m) | 3.03 | 1.00 | 0.030 | 174.5 |

The cleaning order matters: 33 exact duplicate copies, 85 records without a league, 2,090 remaining goalkeepers, and eight remaining zero-value records are removed. No further rows have missing selected attributes. The resulting groups contain 6,168 defenders, 7,301 midfielders, and 3,088 forwards. Age is calculated at the snapshot date, not the run date.

The raw file contains 157,687 missing cells across 19 columns, mostly optional metadata. Medians and logarithms are used because recorded values are strongly skewed. Fifty-one leagues are represented; 17 have fewer than eight distinct clubs. The 34 operationally “full” leagues contain 15,189 players. Eight clubs is a coverage heuristic, not proof that every club is represented.

## 4. Solution architecture and tool choices

![The actual course-tool workflow. HDFS services run in separate containers; Spark executes as local[2].](figures/01_pipeline.png)

Figure 2. The actual course-tool workflow. HDFS services run in separate containers; Spark executes as local[2].

| Course tool | Use and reason for choosing it |
| --- | --- |
| HDFS 3.4.3 | Durable shared filesystem for raw data, Iceberg files and graph checkpoints; separates storage from transient analysis containers. |
| Iceberg 1.11.0 | Typed, partitioned analytical tables with schema evolution and snapshots; records the states used by later findings. |
| Spark 3.5.9 | DataFrames and SQL perform cleaning, statistics and peer joins in the same engine. MLlib adds scaling, KMeans and regression. |
| GraphFrames 0.12.2 | Represents player relationships and executes motifs, connected components and PageRank directly on Spark DataFrames. |

The four course technologies each have a concrete role; MLlib and local plotting are not counted as additional course tools. Every finding uses Spark and persisted Iceberg/HDFS data, and Finding 5 additionally uses GraphFrames. Matplotlib renders the saved results locally. The 18,773-row input does not itself require a cluster: this project demonstrates the toolchain, not a distributed-performance advantage.

## 4.1 HDFS and Iceberg implementation

HDFS stores the unchanged source under a run-specific path. The runner verifies the CSV checksum before upload and refuses an existing run location. This preserves provenance and prevents an accidental overwrite of group data. The excerpt below uses the same filesystem API as the executed input-preparation script.

[2] Apache Hadoop, “HDFS Architecture,” version 3.4.3, accessed November 30, 2026. (https://hadoop.apache.org/docs/r3.4.3/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html)

```python
path = spark._jvm.org.apache.hadoop.fs.Path
fs = path(HDFS_BASE).getFileSystem(
    spark.sparkContext._jsc.hadoopConfiguration())
fs.copyFromLocalFile(False, False,
    path("file:///input/source.csv"), path(target))
```

Iceberg persists the cleaned players partitioned by league ID. Separate tables hold leagues, scaled features, both valuations, similarity edges and replacement candidates. Creating tables rather than replacing them protects completed runs; adding archetype columns and merging assignments creates a documented table state. Snapshot IDs and file paths are saved as execution evidence.

[3] Apache Iceberg, “Writes,” version 1.11.0 documentation, accessed November 30, 2026. (https://iceberg.apache.org/docs/1.11.0/spark-writes/)

```python
players.writeTo("fc.run.players") \
    .partitionedBy("league_id").create()
spark.sql("""ALTER TABLE fc.run.players
  ADD COLUMNS (archetype STRING,
               archetype_label STRING)""")
```

The fc.run catalog resolves to the current run’s warehouse. It does not refer to the original football.recruitment.players table, which remains unchanged. Iceberg supplies table semantics and provenance; HDFS supplies the underlying storage.

## 4.2 Spark SQL and GraphFrames implementation

Spark expands each focal player into the 25 integer age/rating combinations in a ±2 window, then joins exact keys within an archetype. This avoids an unrestricted comparison of every player with every other player. The join excludes self; grouped counts and percentile_approx produce eligibility and peer medians.

```python
SELECT e.player_id, COUNT(*) AS n_peers,
       PERCENTILE_APPROX(q.value_eur, 0.5) AS median
FROM expanded e JOIN fc.run.players q
  ON q.archetype = e.archetype
 AND q.overall_rating = e.o AND q.age = e.a
 AND q.player_id <> e.player_id
GROUP BY e.player_id
```

GraphFrames searches the retained similarity edges for one- and two-hop candidates. The motif syntax binds vertices and directed edges; the returned DataFrames are filtered to the target stars, deduplicated, checked for price and quality constraints, and reranked by direct style similarity.

[4] GraphFrames, “Motif Finding,” user guide, accessed November 30, 2026. (https://graphframes.io/04-user-guide/04-motif-finding.html)

```python
g = GraphFrame(nodes, edges)
one_hop = g.find("(a)-[e]->(b)")
two_hop = g.find("(a)-[e1]->(b); (b)-[e2]->(c)")
```

Connected components and PageRank are also executed through GraphFrames. The local run uses the GraphX connected-components option and checkpoints/materialization to control query execution. These are actual graph computations, not a graph drawn from a prewritten recommendation list.

## 5. Finding 1: interpretable, overlapping style archetypes

Listed positions hide stylistic differences. We group CB/RB/LB/RWB/LWB as DEF, CDM/CM/CAM/RM/LM as MID, and ST/CF/RW/LW as FWD. For each player, each of 29 skill ratings is reduced by that player’s average skill rating. Height and weight are appended. Spark MLlib StandardScaler centers and scales these 31 features within each position group before KMeans.

[5] Apache Spark, “Clustering,” version 3.5.9 documentation, accessed November 30, 2026. (https://spark.apache.org/docs/3.5.9/ml-clustering.html)

Row centering emphasizes relative strengths instead of simply separating high- and low-rated players; it does not guarantee independence from quality. The graph later uses the same standardized representation. Current overall rating is separately constrained in peer and replacement comparisons.

![Fresh-fit k = 3 scores are 0.2478 (DEF), 0.2054 (MID), and 0.2150 (FWD). Archived scores are shown only for historical comparison.](figures/04_silhouette.png)

Figure 3. Fresh-fit k = 3 scores are 0.2478 (DEF), 0.2054 (MID), and 0.2150 (FWD). Archived scores are shown only for historical comparison.

k = 3 is selected as the best score among the permitted choices 3–8 in each group. k = 2 scores higher but is excluded to retain at least three interpretable styles. Thus three archetypes are a constrained modeling choice, not the unrestricted silhouette optimum. Modest scores indicate overlap rather than sharply separated natural categories.

## 5.1 Archetype interpretation

![Ten illustrative dimensions of the full 31-feature representation. Colors compare clusters with their own position-group baseline.](figures/05_archetype_profiles.png)

Figure 4. Ten illustrative dimensions of the full 31-feature representation. Colors compare clusters with their own position-group baseline.

| Archetype | Interpretive label | Players |
| --- | --- | --- |
| DEF-1 | Defensive centre-backs | 1,494 |
| DEF-2 | Attacking full-backs | 2,733 |
| DEF-3 | Physical aerial defenders | 1,941 |
| MID-1 | Attacking technicians | 2,348 |
| MID-2 | Tackling midfielders | 2,675 |
| MID-3 | Tall defensive midfielders | 2,278 |
| FWD-1 | Forwards with defensive strengths | 579 |
| FWD-2 | Aerial target forwards | 1,184 |
| FWD-3 | Agile mobile forwards | 1,325 |

Labels describe relative style, not validated tactical roles. CAM players split 1,059 / 1,136 / 274 across midfield archetypes.

## 6. Finding 2: low relative value is not automatically a bargain

A player’s peers share an archetype and are within ±2 overall-rating points and ±2 years, excluding the player themself. We require at least ten peers and define the value ratio as recorded value divided by the peer median. A strict ratio below 0.75 flags the player. Spark percentile_approx retains the original median convention; display rounding is not used to decide the flag.

![Threshold sensitivity and peer-relative values. The submission flags 728 of 16,229 eligible players (4.49%).](figures/08_valuation_and_threshold.png)

Figure 5. Threshold sensitivity and peer-relative values. The submission flags 728 of 16,229 eligible players (4.49%).

In the fresh-fit submission, the 0.50 cutoff finds four players; 0.60 finds 59, 0.70 finds 390, and 0.80 finds 1,204. The final 0.75 threshold was selected after inspecting counts, so the analysis is exploratory. It is not a calibrated false-positive rate.

Flagged players average 28.0 years versus 25.4 among eligible unflagged players, and their potential is about 2.5 points below peers. At league level, average rating and the median value ratio correlate at about 0.87 among 41 leagues with at least 100 eligible players. Age, potential and league composition can explain apparent discounts; the flag is a screening signal.

## 7. Finding 3: league context changes who looks inexpensive

League strength is the mean overall rating of represented outfield players, rounded to two decimals. We exclude leagues with fewer than eight clubs and divide the remaining 34 into four NTILE groups (9, 9, 8 and 8 leagues). Tier 1 is strongest. Version B adds a same-tier condition to the existing archetype, age, quality and minimum-peer rules.

![Comparison on the same 13,868 players eligible in both versions. The other 13,058 players in this cohort are flagged by neither.](figures/10_league_tier_comparison.png)

Figure 6. Comparison on the same 13,868 players eligible in both versions. The other 13,058 players in this cohort are flagged by neither.

Version A flags 562 players in this shared cohort and Version B flags 565, but only 317 appear in both. The 245 removed and 248 added players show that a small change in total size conceals a major change in membership. Jaccard overlap is 0.391 and Spark percent-rank correlation is 0.752. The latter uses PERCENT_RANK on displayed ratios; it is not a conventional Spearman calculation with average tied ranks.

Tier 4’s flagged share falls from 12.1% to 5.6%; Tier 1’s rises from 0.5% to 2.6%. Within-tier median ratios become 1.0. This makes comparisons more locally relevant, but does not prove that league bias has been eliminated: the strength proxy is derived from the same ratings, and potential and other factors still differ. Version B is carried into the later analysis.

## 8. Finding 4: age and potential reshape the value comparison

For 15,189 players in full leagues, younger groups have more potential-rating headroom while older groups have little. Comparing an age-≤21 player with potential X to players already rated X gives median recorded-price ratios of 7–24% over X = 68–88, requiring at least five observations in each comparison group. This measures the price of uncertain potential versus current ability; it does not observe future development.

![Age contrasts use full-precision Spark coefficients. Potential-price comparisons use different players in the same snapshot, not a longitudinal forecast.](figures/12_age_and_potential.png)

Figure 7. Age contrasts use full-precision Spark coefficients. Potential-price comparisons use different players in the same snapshot, not a longitudinal forecast.

The explanatory model is ln(value) = b0 + b1 overall + b2 potential + b3 age + b4 age² + b5 league mean overall. The quadratic term makes the age association vary with age. A one-year contrast holding the other regressors fixed is 100 × [exp(b3 + b4(2a + 1)) - 1].

That contrast is approximately -0.5% at age 20, -4.4% at 24, -8.1% at 28, -11.7% at 32, and -13.4% at 34. It should not be described as an observed annual depreciation rate. A player’s ability, potential, situation and market conditions can also change over time.

## 8.1 Regression interpretation and prospect screening

| Predictor | Coefficient | Interpretation |
| --- | --- | --- |
| Overall rating | 0.153560 | One point corresponds to about +16.6% value, holding the others fixed. |
| Potential rating | 0.040444 | One point corresponds to about +4.1% value. |
| Age | 0.198123 | Must be interpreted jointly with age squared. |
| Age squared | -0.004961 | Produces the progressively more negative age contrast. |
| League mean overall | 0.002513 | One point corresponds to about +0.25% value. |
| Intercept | -0.905751 | Model constant; not a meaningful standalone player valuation. |

The in-sample R² is 0.9764, with RMSE 0.1935 in log units. The fit is consistent with a tightly structured game-value system. It is not out-of-sample accuracy, causal evidence, or validation on real transfer fees. The supplementary diagnostics show residual structure despite the high R².

There are 158 players aged 23 or under flagged by the tier-aware rule. A separate prospect table restricts potential to at least 78 and ranks eligible young players by their ratio; the exported table contains only its first 50 rows. Flagged examples include Fabio Miretti (21, overall 74, potential 80, €6.5m) and Lucas Erik Holger Bergvall (19, overall 76, potential 87, €15.5m). The potential filter alone does not imply a ratio below 0.75.

For recruitment, these comparisons distinguish a lower-cost development option from an immediate-performance substitute. Potential can fail to materialize, and a low ratio can reflect omitted costs or constraints. These names are dataset candidates for further investigation, not confirmed transfer opportunities.

## 9. Finding 5: a constrained similarity graph supports replacement search

Graph nodes are the 8,730 players rated at least 65 in the 34 full leagues: 3,261 DEF, 3,910 MID and 1,559 FWD. Each player links to the 20 highest-cosine-similarity targets in the same position group whose overall rating is between eight below and two above the source. This produces 174,600 directed edges with mean similarity about 0.711.

| Graph result | Interpretation |
| --- | --- |
| 3 connected components | Exactly the three position groups; separation is imposed by edge eligibility. |
| Mean / median in-degree: 20 / 15 | Incoming degree is skewed despite fixed out-degree. |
| Maximum in-degree: 197 | Some profiles are common destinations under the candidate rules. |
| 122 zero-in-degree players | Absence of incoming links is not a direct measure of uniqueness or quality. |

GraphFrames finds 100 direct star-neighbor pairs and 582 additional two-hop pairs for Haaland, Salah, Rodri, van Dijk and Hakimi. After retaining cheaper candidates no more than eight overall points below the star, 144 star-candidate pairs remain. They are not necessarily 144 distinct people. Two-hop candidates are reranked using direct similarity to the star rather than path length alone.

The average similarity of the five nearest retained neighbors provides a more useful profile-uniqueness proxy than incoming degree. Among players rated 84+, some forwards have relatively distant substitutes, but this also reflects smaller position pools and rating constraints. PageRank describes centrality in this constructed graph, not sporting ability. Five supplementary ego-network figures show the actual directed neighborhoods.

## 9.1 Budget, quality and style trade-offs

![All 144 retained star-candidate pairs. Highlighted recommendations satisfy at least 50% saving, age ≤30, and tier 1–2, then maximize direct similarity.](figures/14_replacement_tradeoffs.png)

Figure 8. All 144 retained star-candidate pairs. Highlighted recommendations satisfy at least 50% saving, age ≤30, and tier 1–2, then maximize direct similarity.

The original stricter rule required at least 75% saving, no more than four overall points lost, age at most 30, and tier 1–2. It returns no candidate. The follow-up rule relaxes saving to 50% and allows the inherited eight-point rating drop. This relaxation is material: a similar style vector does not make an eight-point-lower player an equivalent performer.

Savings above 75% concentrate among older candidates. In the 75–90% saving band, 67.7% are aged 31 or above; all eight candidates saving 90% or more are at least 31. The workflow exposes this trade-off instead of treating the largest apparent discount as automatically desirable.

## 9.2 Five replacement case studies

| Star | Candidate | Age | Saving | Cosine | Gap |
| --- | --- | --- | --- | --- | --- |
| Hakimi | Marcos Llorente | 30 | 59.2% | 0.8753 | -3 |
| Haaland | Alexander Sørloth | 29 | 80.3% | 0.7104 | -8 |
| Salah | Ronaldo Cabrais | 29 | 64.9% | 0.8274 | -8 |
| Rodri | Manuel Locatelli | 27 | 62.8% | 0.8968 | -8 |
| Van Dijk | Manuel Obafemi Akanji | 29 | 59.4% | 0.7943 | -7 |

The gap is candidate overall rating minus star overall rating. All five candidates satisfy the same follow-up conditions. Llorente is the closest quality match in this shortlist, only three points below Hakimi. Locatelli has the strongest style similarity among the selected recommendations, but is eight points below Rodri. Sørloth saves the most recorded value and has the lowest similarity of the five; Haaland has no candidate satisfying similarity at least 0.80 in the separate maximum-saving comparison.

A second ranking maximizes saving subject only to cosine similarity at least 0.80 among retained candidates. It selects Jordi Alba, Mahrez, Partey and Acerbi for four stars, but these players are older than the age-30 limit used above. These are different decision rules and should not be presented as interchangeable recommendations.

A real recruitment decision would also check player identity, transfer availability, contract obligations, wages, injury history, tactical responsibilities and scouting evidence. The recorded game values are not executable offers. The case studies demonstrate a reproducible screening method and its constraints, rather than a purchasing recommendation.

## 10. Reproducibility and model sensitivity

![Historical comparison: Eve’s 726-player list and the submission’s 728-player list share 571 players. The differing lists are not interchangeable baselines.](figures/18_shortlist_stability.png)

Figure 9. Historical comparison: Eve’s 726-player list and the submission’s 728-player list share 571 players. The differing lists are not interchangeable baselines.

The main report uses the fresh-fit submission throughout. The default command refits with ordered input and recorded settings; a separate reproduction mode loads published scaler/KMeans models and recalculates the analysis from the raw CSV. Both routes must pass exact assignment, flag-membership and complete-table checks. A mismatch fails validation; counts or flags are never adjusted to pass.

| Group | Players changing cluster* | Adjusted Rand index |
| --- | --- | --- |
| DEF | 3,043 / 6,168 | 0.374 |
| MID | 2,465 / 7,301 | 0.380 |
| FWD | 353 / 3,088 | 0.690 |

*Historical labels are aligned before counting changes. Repeated new fits and published-model reproduction agree on all 16,557 assignments and all 728 flagged IDs. Eve’s missing fitted artifacts prevent exact recovery of her original fit. Her 726-player output is preserved as historical evidence; it is not the expected result of the submission command.

## 11. Limitations and future work

The data are a single game snapshot, not longitudinal match or transfer observations. Labels such as “undervalued,” “potential” and “replacement” are operational definitions. There is no observed bargain label, future performance outcome, or transaction-price validation. The age regression is explanatory and uses the fitting sample for its reported R².

Peer matching omits potential, contract state, wages, injury history and availability. The ±2 age window is coarse where the age-value relationship is nonlinear. The 0.75 cutoff and minimum three clusters are chosen analytical policies. Mean player rating is an internal league-strength proxy, while the eight-club coverage rule cannot establish complete league representation. These choices can change the shortlist.

The graph restricts candidate positions, ratings and neighborhoods before ranking. Its three components are therefore expected, and centrality or nearest-neighbor uniqueness is conditional on the candidate pool. The high similarity of two profiles does not establish comparable quality or role compatibility. Exact original-model recovery remains unresolved because fitted artifacts were not supplied.

### Next steps

First, validate shortlisted identities and add real transfer, contract, wage and injury information with documented units and provenance. Second, use multiple snapshots and temporal holdouts to test whether the screening rules relate to realized development or transactions. Third, evaluate clustering seeds, peer windows, eligibility counts and neighborhood sizes systematically, reporting membership stability rather than only counts. Fourth, compare the graph shortlist with football-specific scouting assessments. Finally, benchmark larger data and multiple workers before claiming a scalability advantage.

The present architecture supports these extensions, but they are future work. The original group Iceberg table is preserved, each new run has isolated storage, and source/model hashes make changes traceable.

## 12. Work distribution and conclusion

| Member | Contribution and status |
| --- | --- |
| Eve Widdifield | Original methodology, Spark analysis scripts, five findings, initial charts, and coding notes. Completed original work. |
| James Lyons | Course environment and data preparation; independent reproduction and validation; currency correction; model preservation; report figures and written report. Completed for this report. |
| Tardu Akinci | Joint presentation preparation and delivery with Gadmar Belamide. Planned. |
| Gadmar Belamide | Joint presentation preparation and delivery with Tardu Akinci. Planned. |

Presentation responsibilities are planned at the time of writing; they are not represented as already completed.

### Conclusion

The five findings support a contextual recruitment process: identify relative style, compare players with relevant peers, control league composition, distinguish development potential from immediate ability, and inspect the budget-quality trade-off in graph candidates. The submitted 728-player baseline is reproducible using the published models and passes an independent fresh-refit check. Its difference from the historical result exposes sensitivity to the fitted clusters. The useful output is therefore an auditable decision aid with explicit uncertainty and constraints, rather than a definitive bargain list.

### Reproduction and deliverables

Deliverables include the pipeline, saved models, 25 figures, gallery, column dictionary and validation evidence. The submission_train and submission_replay runs execute all stages and match the fresh-fit baseline. The reproduction guide gives the professor’s commands and expected checks; report_reference preserves the historical comparison.

## References and evidence

DS8003. “Final Project Description.” Supplied course handout, pp. 1–2 and 5. Report rubric and approved example dataset list.

Öztürk, Samet. “EA Sports FC 25 + Real Player Data (SoFIFA Merge).” Kaggle. Snapshot reviewed: July 17, 2025. Accessed November 30, 2026.

https://www.kaggle.com/datasets/sametozturkk/ea-sports-fc-25-real-player-data-sofifa-merge

Apache Hadoop. “HDFS Architecture.” Version 3.4.3. Accessed November 30, 2026.

https://hadoop.apache.org/docs/r3.4.3/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html

Apache Iceberg. “Writes.” Version 1.11.0 documentation. Accessed November 30, 2026.

https://iceberg.apache.org/docs/1.11.0/spark-writes/

Apache Spark. “Clustering.” Version 3.5.9 documentation. Accessed November 30, 2026.

https://spark.apache.org/docs/3.5.9/ml-clustering.html

GraphFrames. “Motif Finding” and “Traversals and Connectivity.” User guide. Accessed November 30, 2026.

https://graphframes.io/04-user-guide/04-motif-finding.html

Widdifield, Eve. “DS8003 Final Project – Coding Notes (for the write-up).” Supplied project archive, with scripts, tables, charts and logs. Original methodological and reference-result evidence.

Lyons, James, and Eve Widdifield. Football recruitment reproduction repository and verified run evidence. Published fresh-fit submission and independent train/reproduction checks, executed November 30, 2026 (Toronto).

https://github.com/lyonsjx/football-recruitment/tree/codex/eve-reproduction-fixes/reproduction/eve

Primary result evidence: Spark-generated tables under runs/report_training/tables; submission/baseline.json; submission_check.json for each independent run; course_execution.json; regression_full_precision.json; and figure_manifest.json. The raw CSV SHA-256 is 576bf5dd7a178ae285f2ee6167a1fe2cebf58a36312e07c08d6cd63a812874b7.
