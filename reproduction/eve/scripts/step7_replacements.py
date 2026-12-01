"""
DS8003 Final Project - Step 7: Cost-effective player replacement (Finding 5)
Tools: GraphFrames (similarity graph, in-degree, PageRank, connected components, motif search),
       Iceberg (reads players/features/valuation_league/league_strength, writes similarity_edges
       and replacement_candidates), Spark SQL (pairwise similarity with array functions), HDFS (checkpoints)

Similarity graph
  Nodes : players in full leagues with overall >= 65 (realistic replacement level)
  Edges : A -> B when B is one of A's 20 most similar players, in the same position group,
          with B's overall between A-8 and A+2 (a replacement can be a bit weaker, not much stronger)
  Weight: cosine similarity of the style features from Step 3 (1 = identical profile)

Graph analysis
  in-degree   : how often a player is among others' most similar -> common vs unique profiles
  PageRank    : most "central" profiles in the market
  components  : whether the market splits into separate groups

Case studies (5 established players)
  1-hop motif (a)-[e]->(b)           : direct look-alikes
  2-hop motif (a)-[e1]->(b)-[e2]->(c): look-alikes of look-alikes (widens the search)
  For every cheaper candidate: similarity to the star, % saving, overall gap, age, potential,
  league tier, tier-aware value ratio. Trade-off = best similarity achievable at each saving level.

Outputs:
  outputs/tables/step7_graph_stats.csv
  outputs/tables/step7_pagerank_top.csv
  outputs/tables/step7_unique_stars.csv
  outputs/tables/step7_candidates.csv     - all cheaper candidates for the 5 case studies
  outputs/tables/step7_tradeoff.csv       - best similarity at each saving level
  outputs/tables/step7_recommended.csv    - one recommended replacement per case study
"""
import csv
from runtime import OUT, HDFS_BASE, MODE, RUN_DIR
from datetime import datetime
from pyspark.sql import SparkSession, functions as F
from graphframes import GraphFrame

HDFS = "hdfs://namenode:8020"
MIN_OVERALL = 65
MAX_DROP, MAX_ABOVE = 8, 2
TOP_K = 20
STARS = [("Erling Braut Håland", "Manchester City"),
         ("Mohamed Salah Hamed Ghaly", "Liverpool"),
         ("Rodri", "Manchester City"),
         ("Virgil van Dijk", "Liverpool"),
         ("Achraf Hakimi Mouh", "Paris Saint-Germain")]
SAVING_BANDS = [50, 75, 90]

spark = (SparkSession.builder.appName("step7_replacements")
         .config("spark.executorEnv.HADOOP_USER_NAME", "hadoop")
         .config("spark.sql.shuffle.partitions", "64")
         .config("spark.sql.extensions",
                 "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.fc", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.fc.type", "hadoop")
         .config("spark.sql.catalog.fc.warehouse", HDFS_BASE + "/warehouse")
         .config("spark.sql.adaptive.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
spark.sparkContext.setCheckpointDir(HDFS_BASE + "/checkpoints")
print(f"Step 7 run at {datetime.now():%Y-%m-%d %H:%M}")


def save_csv(df, name):
    rows = df.collect()
    with open(f"{OUT}/{name}", "w", newline="", encoding="utf-8-sig") as fh:
        w = csv.writer(fh)
        w.writerow(df.columns)
        w.writerows([list(r) for r in rows])
    print(f"Saved outputs/tables/{name} ({len(rows)} rows)")


#1: Nodes
print("\n===== 1. Nodes =====")
spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW raw_nodes AS
    SELECT p.player_id AS id, p.name, p.age, p.position_group, p.archetype, p.best_position,
           p.overall_rating, p.potential, p.value_eur, p.club_name, p.league, s.tier,
           b.value_ratio_b, f.features,
           SQRT(AGGREGATE(f.features, CAST(0 AS DOUBLE), (acc, x) -> acc + x * x)) AS norm
    FROM fc.run.players p
    JOIN fc.run.league_strength s ON p.league_id = s.league_id
    JOIN fc.run.valuation_league b ON p.player_id = b.player_id
    JOIN fc.run.player_features f ON p.player_id = f.player_id
    WHERE p.overall_rating >= {MIN_OVERALL}
""")
nodes = spark.sql("""
    SELECT id, name, age, position_group, archetype, best_position, overall_rating, potential,
           value_eur, club_name, league, tier, value_ratio_b,
           TRANSFORM(features, x -> x / norm) AS fv
    FROM raw_nodes
""").cache()
nodes.createOrReplaceTempView("n")
print("Nodes:", nodes.count())
nodes.groupBy("position_group").count().orderBy("position_group").show()

#2: Edges (pairwise similarity)
print(f"===== 2. Edges: top {TOP_K} most similar per player =====")
spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW nx AS
    SELECT id, position_group, overall_rating, value_eur, fv, overall_rating + d AS o
    FROM n LATERAL VIEW EXPLODE(SEQUENCE(-{MAX_DROP}, {MAX_ABOVE})) t AS d
""")
pairs = spark.sql("""
    SELECT a.id AS src, b.id AS dst,
           AGGREGATE(ZIP_WITH(a.fv, b.fv, (x, y) -> x * y), CAST(0 AS DOUBLE), (acc, z) -> acc + z) AS similarity,
           b.overall_rating - a.overall_rating AS overall_gap,
           b.value_eur / a.value_eur AS price_ratio
    FROM nx a JOIN n b
      ON b.position_group = a.position_group AND b.overall_rating = a.o AND b.id <> a.id
""")
pairs.createOrReplaceTempView("pairs")
edges = spark.sql(f"""
    SELECT src, dst, ROUND(similarity, 4) AS similarity, overall_gap, ROUND(price_ratio, 4) AS price_ratio
    FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY src ORDER BY similarity DESC, dst ASC) AS rn FROM pairs)
    WHERE rn <= {TOP_K}
""")
edges.writeTo("fc.run.similarity_edges").create()
edges = spark.table("fc.run.similarity_edges").cache()
print("Edges kept:", edges.count())
edges.select(F.round(F.avg("similarity"), 3).alias("avg_similarity"),
             F.round(F.min("similarity"), 3).alias("min_similarity"),
             F.round(F.avg("price_ratio"), 3).alias("avg_price_ratio")).show()

#3: Graph analysis
print("===== 3. Graph analysis (GraphFrames) =====")
g = GraphFrame(nodes.drop("fv"), edges)

indeg = g.inDegrees
deg_stats = (nodes.select("id").join(indeg, "id", "left").na.fill(0, ["inDegree"])
             .agg(F.round(F.avg("inDegree"), 1).alias("avg_in_degree"),
                  F.expr("percentile_approx(inDegree, 0.5)").alias("median_in_degree"),
                  F.max("inDegree").alias("max_in_degree"),
                  F.sum(F.when(F.col("inDegree") == 0, 1).otherwise(0)).alias("players_with_in_degree_0")))

cc = g.connectedComponents(algorithm="graphx")
comp = cc.groupBy("component").count()
n_comp = comp.count()
largest = comp.agg(F.max("count")).first()[0]
stats = deg_stats.withColumn("nodes", F.lit(nodes.count())).withColumn("edges", F.lit(edges.count())) \
    .withColumn("connected_components", F.lit(n_comp)).withColumn("largest_component", F.lit(largest))
stats.show(truncate=False)
save_csv(stats, "step7_graph_stats.csv")

print("Unique stars: overall >= 84 with the fewest players pointing to them (hardest to replace)")
unique = (nodes.drop("fv").join(indeg, "id", "left").na.fill(0, ["inDegree"])
          .where("overall_rating >= 84")
          .select("name", "best_position", "archetype", "overall_rating", "inDegree",
                  F.round(F.col("value_eur") / 1e6, 1).alias("value_m"), "club_name")
          .orderBy("inDegree", F.desc("overall_rating")))
unique.show(15, truncate=False)
save_csv(unique, "step7_unique_stars.csv")

print("PageRank: most central player profiles")
pr = g.pageRank(resetProbability=0.15, maxIter=10)
top_pr = (pr.vertices.select("name", "best_position", "archetype", "overall_rating",
                             F.round(F.col("value_eur") / 1e6, 2).alias("value_m"), "league",
                             F.round("pagerank", 3).alias("pagerank"))
          .orderBy(F.desc("pagerank")).limit(15))
top_pr.show(truncate=False)
save_csv(top_pr, "step7_pagerank_top.csv")

#4: Case studies
print("===== 4. Case studies =====")
star_rows = []
for name, club in STARS:
    r = nodes.where((F.col("name") == name) & (F.col("club_name") == club)).select("id").first()
    if r is None:
        print(f"!! Not found: {name} ({club})")
    else:
        star_rows.append(r["id"])
stars = nodes.where(F.col("id").isin(star_rows)).select(
    F.col("id").alias("star_id"), F.col("name").alias("star"), F.col("overall_rating").alias("star_overall"),
    F.col("value_eur").alias("star_value"), F.col("fv").alias("star_fv"))
stars.select("star", "star_overall", (F.col("star_value") / 1e6).alias("star_value_m")).show(truncate=False)

one_hop = (g.find("(a)-[e]->(b)").where(F.col("a.id").isin(star_rows))
           .select(F.col("a.id").alias("star_id"), F.col("b.id").alias("cand_id"), F.lit("1-hop").alias("found_by")))
two_hop = (g.find("(a)-[e1]->(b); (b)-[e2]->(c)").where(F.col("a.id").isin(star_rows))
           .where(F.col("c.id") != F.col("a.id"))
           .select(F.col("a.id").alias("star_id"), F.col("c.id").alias("cand_id"), F.lit("2-hop").alias("found_by")))
found = (one_hop.unionByName(two_hop)
         .groupBy("star_id", "cand_id").agg(F.min("found_by").alias("found_by")))   # '1-hop' < '2-hop'
print("Candidates found by motif search:")
found.groupBy("found_by").count().show()

cand = (found.join(stars, "star_id")
        .join(nodes.withColumnRenamed("id", "cand_id"), "cand_id")
        .where(F.col("value_eur") < F.col("star_value"))
        .where(F.col("overall_rating") >= F.col("star_overall") - MAX_DROP)
        .withColumn("similarity", F.round(F.aggregate(F.zip_with("star_fv", "fv", lambda x, y: x * y),
                                                      F.lit(0.0), lambda acc, z: acc + z), 4))
        .select("star", "found_by", "name", "age", "best_position", "archetype", "overall_rating",
                (F.col("overall_rating") - F.col("star_overall")).alias("overall_gap"), "potential",
                F.round(F.col("value_eur") / 1e6, 2).alias("value_m"),
                F.round(100 * (1 - F.col("value_eur") / F.col("star_value")), 1).alias("saving_pct"),
                "similarity", F.round(1 - F.col("similarity"), 4).alias("similarity_lost"),
                "tier", "value_ratio_b", "club_name", "league"))
cand.cache()
save_csv(cand.orderBy("star", F.desc("similarity")), "step7_candidates.csv")

for r in stars.select("star").collect():
    print(f"\n--- {r['star']}: 10 most similar cheaper players ---")
    cand.where(F.col("star") == r["star"]).orderBy(F.desc("similarity")) \
        .drop("star").show(10, truncate=False)

#5: Trade-off and recommendation
print("===== 5. Similarity lost vs money saved =====")
cand.createOrReplaceTempView("cand")
trade = spark.sql(f"""
    SELECT star, band AS min_saving_pct,
           MAX_BY(name, similarity) AS best_candidate,
           MAX(similarity) AS best_similarity,
           ROUND(1 - MAX(similarity), 4) AS similarity_lost,
           MAX_BY(saving_pct, similarity) AS saving_pct,
           MAX_BY(overall_gap, similarity) AS overall_gap,
           COUNT(*) AS candidates
    FROM cand CROSS JOIN (SELECT EXPLODE(ARRAY({",".join(map(str, SAVING_BANDS))})) AS band)
    WHERE saving_pct >= band
    GROUP BY star, band ORDER BY star, band
""")
trade.show(30, truncate=False)
save_csv(trade, "step7_tradeoff.csv")

print("Recommended replacement: saves 75%+, at most 4 overall below, age <= 30, tier 1-2, most similar")
rec = spark.sql("""
    SELECT star, name, age, best_position, overall_rating, overall_gap, potential, value_m,
           saving_pct, similarity, tier, club_name, league FROM (
      SELECT *, ROW_NUMBER() OVER (PARTITION BY star ORDER BY similarity DESC) AS rn
      FROM cand WHERE saving_pct >= 75 AND overall_gap >= -4 AND age <= 30 AND tier <= 2)
    WHERE rn = 1 ORDER BY star
""")
rec.show(truncate=False)
save_csv(rec, "step7_recommended.csv")

cand.writeTo("fc.run.replacement_candidates").create()
print("Wrote fc.run.replacement_candidates")
spark.stop()
