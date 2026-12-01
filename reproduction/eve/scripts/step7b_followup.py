"""
DS8003 Final Project - Step 7b: Follow-up on the replacement analysis (Finding 5)
Tools: GraphFrames (motif search for ego networks), Iceberg (reads similarity_edges and
       replacement_candidates from Step 7), Spark SQL

Fixes / additions after the first Step 7 run:
  a) Uniqueness: in-degree is biased for top players (edges only point to players rated at most
     2 above the source, so very few players can point to a 90-rated star). Instead, uniqueness =
     average similarity of a player's 5 closest look-alikes (out-edges), which has no such bias.
  b) Recommendation: the first rule (save 75%+ AND at most 4 overall below) found nobody, because
     each overall point adds ~17% to value. New rule: save 50%+, age <= 30, tier 1-2, most similar.
     Also: the biggest saving that still keeps similarity >= 0.80.
  c) Savings vs age: are big savings only possible with older players?
  d) Ego networks: each star, its direct look-alikes, and the links between them (for a network chart).

Outputs:
  outputs/tables/step7b_uniqueness.csv
  outputs/tables/step7b_recommended.csv
  outputs/tables/step7b_saving_bands.csv
  outputs/tables/step7b_ego_nodes.csv, step7b_ego_edges.csv
"""
import csv
from runtime import OUT, HDFS_BASE, MODE, RUN_DIR
from datetime import datetime
from pyspark.sql import SparkSession, functions as F
from graphframes import GraphFrame

HDFS = "hdfs://namenode:8020"
STARS = [("Erling Braut Håland", "Manchester City"),
         ("Mohamed Salah Hamed Ghaly", "Liverpool"),
         ("Rodri", "Manchester City"),
         ("Virgil van Dijk", "Liverpool"),
         ("Achraf Hakimi Mouh", "Paris Saint-Germain")]

spark = (SparkSession.builder.appName("step7b_followup")
         .config("spark.executorEnv.HADOOP_USER_NAME", "hadoop")
         .config("spark.sql.extensions",
                 "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.fc", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.fc.type", "hadoop")
         .config("spark.sql.catalog.fc.warehouse", HDFS_BASE + "/warehouse")
         .config("spark.sql.adaptive.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print(f"Step 7b run at {datetime.now():%Y-%m-%d %H:%M}")


def save_csv(df, name):
    rows = df.collect()
    with open(f"{OUT}/{name}", "w", newline="", encoding="utf-8-sig") as fh:
        w = csv.writer(fh)
        w.writerow(df.columns)
        w.writerows([list(r) for r in rows])
    print(f"Saved outputs/tables/{name} ({len(rows)} rows)")


nodes = spark.sql("""
    SELECT p.player_id AS id, p.name, p.age, p.position_group, p.archetype, p.best_position,
           p.overall_rating, p.potential, ROUND(p.value_eur / 1e6, 2) AS value_m, p.club_name, s.tier
    FROM fc.run.players p JOIN fc.run.league_strength s ON p.league_id = s.league_id
    WHERE p.overall_rating >= 65
""").localCheckpoint(eager=True)
edges = spark.table("fc.run.similarity_edges")
g = GraphFrame(nodes, edges)
nodes.createOrReplaceTempView("n")
edges.createOrReplaceTempView("e")

#a) Uniqueness
print("\n===== a) Uniqueness: avg similarity of the 5 closest look-alikes =====")
spark.sql("""
    CREATE OR REPLACE TEMP VIEW top5 AS
    SELECT src, AVG(similarity) AS top5_similarity FROM (
      SELECT src, similarity, ROW_NUMBER() OVER (PARTITION BY src ORDER BY similarity DESC) AS rn FROM e)
    WHERE rn <= 5 GROUP BY src
""")
spark.sql("""
    SELECT CASE WHEN overall_rating >= 84 THEN '84+' WHEN overall_rating >= 75 THEN '75-83'
                ELSE '65-74' END AS overall_band,
           COUNT(*) AS players, ROUND(AVG(top5_similarity), 3) AS avg_top5_similarity
    FROM n JOIN top5 ON n.id = top5.src GROUP BY 1 ORDER BY 1
""").show()
uniq = spark.sql("""
    SELECT name, best_position, archetype, overall_rating, value_m, club_name,
           ROUND(top5_similarity, 3) AS top5_similarity
    FROM n JOIN top5 ON n.id = top5.src WHERE overall_rating >= 84
    ORDER BY top5_similarity ASC
""")
print("Most unique players rated 84+ (lowest = hardest to replace):")
uniq.show(12, truncate=False)
print("Least unique players rated 84+ (easiest to replace):")
uniq.orderBy(F.desc("top5_similarity")).show(8, truncate=False)
save_csv(uniq, "step7b_uniqueness.csv")

#b) Recommendations
print("===== b) Recommended replacements =====")
spark.table("fc.run.replacement_candidates").createOrReplaceTempView("cand")
rec = spark.sql("""
    SELECT 'Like-for-like: save 50%+, age <= 30, tier 1-2, most similar' AS rule, * FROM (
      SELECT star, name, age, best_position, overall_rating, overall_gap, potential, value_m,
             saving_pct, similarity, tier, club_name,
             ROW_NUMBER() OVER (PARTITION BY star ORDER BY similarity DESC) AS rn
      FROM cand WHERE saving_pct >= 50 AND age <= 30 AND tier <= 2) WHERE rn = 1
    UNION ALL
    SELECT 'Max saving with similarity >= 0.80' AS rule, * FROM (
      SELECT star, name, age, best_position, overall_rating, overall_gap, potential, value_m,
             saving_pct, similarity, tier, club_name,
             ROW_NUMBER() OVER (PARTITION BY star ORDER BY saving_pct DESC) AS rn
      FROM cand WHERE similarity >= 0.80) WHERE rn = 1
""").drop("rn").orderBy("star", "rule")
rec.show(truncate=False)
save_csv(rec, "step7b_recommended.csv")

#c) Savings vs age
print("===== c) Candidates by saving level =====")
bands = spark.sql("""
    SELECT CASE WHEN saving_pct < 25 THEN '1: <25%' WHEN saving_pct < 50 THEN '2: 25-50%'
                WHEN saving_pct < 75 THEN '3: 50-75%' WHEN saving_pct < 90 THEN '4: 75-90%'
                ELSE '5: 90%+' END AS saving_band,
           COUNT(*) AS candidates, ROUND(AVG(age), 1) AS avg_age,
           ROUND(100 * AVG(CASE WHEN age >= 31 THEN 1 ELSE 0 END), 1) AS pct_aged_31_plus,
           ROUND(AVG(similarity), 3) AS avg_similarity, ROUND(AVG(overall_gap), 1) AS avg_overall_gap,
           ROUND(100 * AVG(CASE WHEN tier >= 3 THEN 1 ELSE 0 END), 1) AS pct_tier_3_4
    FROM cand GROUP BY 1 ORDER BY 1
""")
bands.show(truncate=False)
save_csv(bands, "step7b_saving_bands.csv")

#d) Ego networks (GraphFrames motifs)
print("===== d) Ego networks of the 5 stars =====")
star_ids = [r["id"] for name, club in STARS
            for r in nodes.where((F.col("name") == name) & (F.col("club_name") == club)).select("id").collect()]
hop1 = (g.find("(a)-[e]->(b)").where(F.col("a.id").isin(star_ids))
        .select(F.col("a.name").alias("star"), F.col("a.id").alias("src"), F.col("b.id").alias("dst"),
                F.col("e.similarity").alias("similarity")))
members = hop1.select("star", F.col("dst").alias("id")).union(
    hop1.select("star", F.col("src").alias("id"))).distinct().localCheckpoint(eager=True)
between = (g.find("(b)-[e]->(c)")
           .select(F.col("b.id").alias("src"), F.col("c.id").alias("dst"), F.col("e.similarity").alias("similarity"))
           .join(members.withColumnRenamed("id", "src"), "src")
           .join(members.withColumnRenamed("id", "dst").withColumnRenamed("star", "star2"), "dst")
           .where("star = star2").drop("star2"))
between = between.localCheckpoint(eager=True)
hop1 = hop1.localCheckpoint(eager=True)
ego_edges = (hop1.unionByName(between.select("star", "src", "dst", "similarity")).distinct()
             .join(nodes.select(F.col("id").alias("src"), F.col("name").alias("src_name")), "src")
             .join(nodes.select(F.col("id").alias("dst"), F.col("name").alias("dst_name")), "dst")
             .select("star", "src_name", "dst_name", "similarity"))
ego_nodes = members.join(nodes, "id").select("star", "name", "age", "overall_rating", "value_m", "tier")
ego_nodes.groupBy("star").count().show(truncate=False)
save_csv(ego_nodes, "step7b_ego_nodes.csv")
save_csv(ego_edges, "step7b_ego_edges.csv")
spark.stop()
