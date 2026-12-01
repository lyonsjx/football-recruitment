"""
DS8003 Final Project - Step 3: Player archetypes (Finding 1)
Tools: Iceberg (read players, schema change + MERGE, new features table), Spark SQL,
       Spark MLlib KMeans (extra tool, outside the 4 course tools)

Method:
  - Features = the 29 skill ratings minus each player's own average skill rating (so clusters
    describe playing STYLE, not overall quality) + height + weight.
  - Standardised and clustered separately for DEF, MID and FWD.
  - k chosen by the best silhouette score between 3 and 8 (k=2 is printed but not chosen,
    because two clusters are too broad to be useful archetypes).

Iceberg changes:
  fc.run.players         - new columns archetype, archetype_label (ALTER TABLE + MERGE INTO)
  fc.run.player_features - scaled feature vector per player (used for similarity in Step 7)

Outputs:
  outputs/tables/step3_k_selection.csv       - silhouette score for each k
  outputs/tables/step3_cluster_summary.csv   - size, ratings, age, value and top skills per archetype
  outputs/tables/step3_cluster_profiles.csv  - average scaled score of every feature per archetype (heatmap)
  outputs/tables/step3_cluster_positions.csv - archetype vs best_position (do archetypes go beyond positions?)
"""
import csv
from runtime import OUT, HDFS_BASE, MODE, RUN_DIR
from datetime import datetime
from functools import reduce
from pyspark.sql import SparkSession, DataFrame, functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler, StandardScalerModel
from pyspark.ml.clustering import KMeans, KMeansModel
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.sql.types import ArrayType, DoubleType

HDFS = "hdfs://namenode:8020"
K_RANGE = range(2, 9)
MIN_K = 3
SEED = 42

spark = (SparkSession.builder.appName("step3_archetypes")
         .config("spark.executorEnv.HADOOP_USER_NAME", "hadoop")
         .config("spark.sql.extensions",
                 "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.fc", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.fc.type", "hadoop")
         .config("spark.sql.catalog.fc.warehouse", HDFS_BASE + "/warehouse")
         .config("spark.sql.adaptive.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print(f"Step 3 run at {datetime.now():%Y-%m-%d %H:%M}")


def save_csv(df, name):
    rows = df.collect()
    with open(f"{OUT}/{name}", "w", newline="", encoding="utf-8-sig") as fh:
        w = csv.writer(fh)
        w.writerow(df.columns)
        w.writerows([list(r) for r in rows])
    print(f"Saved outputs/tables/{name} ({len(rows)} rows)")


SKILLS = ["crossing", "finishing", "heading_accuracy", "short_passing", "volleys", "dribbling",
          "curve", "fk_accuracy", "long_passing", "ball_control", "acceleration", "sprint_speed",
          "agility", "reactions", "balance", "shot_power", "jumping", "stamina", "strength",
          "long_shots", "aggression", "interceptions", "positioning", "vision", "penalties",
          "composure", "defensive_awareness", "standing_tackle", "sliding_tackle"]
FEATURE_NAMES = SKILLS + ["height_cm", "weight_kg"]

#1: Build features
players = spark.table("fc.run.players")
df = players.withColumn("skill_mean", sum(F.col(c) for c in SKILLS) / len(SKILLS))
for c in SKILLS:
    df = df.withColumn(f"{c}_c", F.col(c) - F.col("skill_mean"))
FEATS = [f"{c}_c" for c in SKILLS] + ["height_cm", "weight_kg"]

# vector -> plain array
vector_to_array = F.udf(lambda v: [float(x) for x in v.toArray()], ArrayType(DoubleType()))

evaluator = ClusteringEvaluator(featuresCol="features", predictionCol="prediction",
                                metricName="silhouette", distanceMeasure="squaredEuclidean")

# Reference mode reuses supplied IDs/assignments; train mode fits a NEW model.
import json
assignments = None
if MODE == "reference":
    assignments = (spark.read.option("header", True)
        .csv("file:///verify/reference/tables/step4_valuation.csv")
        .select("player_id", "archetype"))
    assert assignments.count() == assignments.select("player_id").distinct().count()
    assert not assignments.where("player_id IS NULL OR archetype IS NULL").limit(1).count()
    assert not assignments.join(players, "player_id", "left_anti").limit(1).count()
    assert not players.join(assignments, "player_id", "left_anti").limit(1).count()
    assert not (players.join(assignments, "player_id")
        .where(F.substring("archetype", 1, 3) != F.col("position_group")).limit(1).count())

k_rows, results, choices = [], [], []
for g in ["DEF", "MID", "FWD"]:
    # Fixed input order and partition count for future fits in this pinned runtime.
    gdf = (df.where(F.col("position_group") == g)
           .repartition(1).sortWithinPartitions("player_id"))
    raw_vec = VectorAssembler(inputCols=FEATS, outputCol="raw_features").transform(gdf)
    scaler = (StandardScalerModel.load("file:///verify/submission/models/" + g + "/scaler")
              if MODE == 'reproduce' else
              StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True).fit(raw_vec))
    scaler.write().save("file://" + str(RUN_DIR / "models" / g / "scaler"))
    vec = scaler.transform(raw_vec).cache()
    vec.count()
    if MODE == "reference":
        assigned = vec.join(assignments, "player_id").withColumn(
            "prediction", (F.regexp_extract("archetype", r"-(\d+)$", 1).cast("double") - 1))
        score = evaluator.evaluate(assigned)
        k_rows.append((g, 3, round(score, 4)))
        results.append(assigned.select("player_id", "position_group", "archetype",
                                       vector_to_array("features").alias("features")))
        choices.append({"position_group": g, "assignment_source": "supplied CSV", "silhouette": score})
    else:
        best = None
        for k in K_RANGE:
            model = (KMeansModel.load("file:///verify/submission/models/" + g + "/kmeans_k" + str(k))
                if MODE == 'reproduce' else KMeans(k=k, seed=SEED, featuresCol="features", predictionCol="prediction",
                maxIter=20, tol=0.0001, initMode="k-means||", initSteps=2,
                distanceMeasure="euclidean").fit(vec))
            model.write().save("file://" + str(RUN_DIR / "models" / g / ("kmeans_k" + str(k))))
            score = evaluator.evaluate(model.transform(vec))
            k_rows.append((g, k, round(score, 4)))
            print(f"{g} k={k} silhouette={score:.8f}")
            if k >= MIN_K and (best is None or score > best[1]):
                best = (k, score, model)
        k, score, model = best
        choices.append({"position_group": g, "selected_k": k, "silhouette": score,
                        "params": {p.name: v for p, v in model.extractParamMap().items()}})
        results.append(model.transform(vec).select("player_id", "position_group",
            F.concat(F.lit(g + "-"), (F.col("prediction") + 1).cast("string")).alias("archetype"),
            vector_to_array("features").alias("features")))

k_df = spark.createDataFrame(k_rows, ["position_group", "k", "silhouette"])
save_csv(k_df, "step3_assignment_silhouette.csv" if MODE == "reference" else "step3_k_selection.csv")
(RUN_DIR / "evidence" / "clustering.json").write_text(json.dumps({
    "mode": MODE, "fresh_kmeans_executed": MODE == "train", "seed": SEED,
    "input_partitions_per_group": 1, "input_sort": "player_id", "choices": choices,
    "features": FEATURE_NAMES, "centering": "subtract each player's 29-skill mean",
    "scaling": "per-position StandardScaler, withMean=True, withStd=True",
    "interpretation": "Train refits the submission; reproduce scores its published fitted models; reference is the historical Eve comparison."
}, indent=2))

pred = reduce(DataFrame.unionByName, results).cache()
save_csv(pred.select("player_id", "position_group", "archetype").orderBy("player_id"), "step3_assignments.csv")

#3: Profiles and automatic labels
print("\n===== 2. Archetype profiles =====")
profiles = (pred.groupBy("position_group", "archetype")
            .agg(*[F.round(F.avg(F.col("features")[i]), 3).alias(n) for i, n in enumerate(FEATURE_NAMES)])
            .orderBy("archetype"))
save_csv(profiles, "step3_cluster_profiles.csv")

# label = the 3 skills that stand out most for that archetype (scaled score vs. its position group)
labels = []
for r in profiles.collect():
    d = r.asDict()
    top = sorted(SKILLS, key=lambda c: d[c], reverse=True)[:3]
    extra = " (tall)" if d["height_cm"] > 0.5 else (" (short)" if d["height_cm"] < -0.5 else "")
    labels.append((r["archetype"], " / ".join(top) + extra))
label_df = spark.createDataFrame(labels, ["archetype", "archetype_label"])
if MODE == "reference":
    label_df = (spark.read.option("header", True)
        .csv("file:///verify/reference/tables/step3_cluster_summary.csv")
        .select("archetype", "archetype_label"))
    assert label_df.count() == label_df.select("archetype").distinct().count() == 9

# save the scaled features first (used for similarity in Step 7), then read them back
pred.select("player_id", "position_group", "archetype", "features") \
    .writeTo("fc.run.player_features").create()
print("Wrote fc.run.player_features:", spark.table("fc.run.player_features").count(), "rows")

# build the MERGE source from the saved table, so it no longer depends on the clustering
# pipeline that reads fc.run.players (Spark refuses to MERGE from such a source)
arch_rows = (spark.table("fc.run.player_features").join(label_df, "archetype")
             .select("player_id", "archetype", "archetype_label").collect())
arch = spark.createDataFrame(arch_rows, "player_id STRING, archetype STRING, archetype_label STRING")
arch.createOrReplaceTempView("arch")

#4: Iceberg: add columns + MERGE
print("\n===== 3. Iceberg: add archetype columns to fc.run.players =====")
existing = [f.name for f in spark.table("fc.run.players").schema.fields]
if "archetype" not in existing:
    spark.sql("ALTER TABLE fc.run.players ADD COLUMNS (archetype STRING, archetype_label STRING)")
    print("Added columns archetype, archetype_label (schema change, no data rewritten)")
spark.sql("""
    MERGE INTO fc.run.players t USING arch s ON t.player_id = s.player_id
    WHEN MATCHED THEN UPDATE SET t.archetype = s.archetype, t.archetype_label = s.archetype_label
""")
print("Rows with an archetype:",
      spark.sql("SELECT COUNT(archetype) FROM fc.run.players").first()[0])
spark.sql("SELECT snapshot_id, committed_at, operation FROM fc.run.players.snapshots "
          "ORDER BY committed_at").show(truncate=False)

#5: Summaries (Spark SQL)
print("\n===== 4. Archetype summary =====")
summary = spark.sql("""
    SELECT position_group, archetype, archetype_label,
           COUNT(*) AS players,
           ROUND(AVG(overall_rating), 1) AS avg_overall,
           ROUND(AVG(potential), 1) AS avg_potential,
           ROUND(AVG(age), 1) AS avg_age,
           ROUND(AVG(height_cm), 1) AS avg_height,
           ROUND(PERCENTILE_APPROX(value_eur, 0.5) / 1e6, 2) AS median_value_m
    FROM fc.run.players GROUP BY position_group, archetype, archetype_label
    ORDER BY archetype
""")
summary.show(30, truncate=False)
save_csv(summary, "step3_cluster_summary.csv")

print("Archetype vs. best_position (counts):")
positions = (spark.table("fc.run.players").groupBy("archetype").pivot("best_position").count()
             .na.fill(0).orderBy("archetype"))
positions.show(30, truncate=False)
save_csv(positions, "step3_cluster_positions.csv")

print("Example players per archetype (highest overall):")
spark.sql("""
    SELECT archetype, name, best_position, overall_rating, club_name FROM (
      SELECT *, ROW_NUMBER() OVER (PARTITION BY archetype ORDER BY overall_rating DESC) AS rn
      FROM fc.run.players) WHERE rn <= 3 ORDER BY archetype, rn
""").show(60, truncate=False)

spark.stop()
