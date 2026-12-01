"""
DS8003 Final Project - Step 5: The impact of league competitiveness (Finding 3)
Tools: Iceberg (reads players/leagues/valuation, writes league_strength + valuation_league),
       Spark SQL (window functions NTILE / PERCENT_RANK, peer joins, rank correlation)

League strength = average overall rating of a league's players (as in the proposal).
  - Only FULL leagues (8+ clubs) are ranked. The 17 partial leagues only include their top clubs,
    so their average is inflated; their players are left out of this step.
  - Full leagues are split into 4 tiers with NTILE(4) (tier 1 = strongest).

Question: does accounting for league strength change who looks undervalued?
  Version A (Step 4): peers = same archetype, overall +/-2, age +/-2
  Version B (here):   peers = same archetype, overall +/-2, age +/-2, AND same league tier
  Same rule in both: undervalued = value_ratio < 0.75 with 10+ peers.
  Compared on the same players (full leagues, 10+ peers in both versions).

Iceberg tables:
  fc.run.league_strength  - league, avg overall, tier
  fc.run.valuation_league - Version B value ratio per player
Outputs:
  outputs/tables/step5_league_tiers.csv
  outputs/tables/step5_version_comparison.csv  - flagged counts, overlap, rank correlation
  outputs/tables/step5_by_tier.csv             - share undervalued per tier, A vs B
  outputs/tables/step5_status_counts.csv       - kept / dropped / new
  outputs/tables/step5_kept.csv                - undervalued in both versions (robust)
  outputs/tables/step5_dropped.csv             - cheap only because of their league
  outputs/tables/step5_new.csv                 - cheap even compared with same-tier peers
  outputs/tables/step5_ratios.csv              - A and B ratio per player (for charts)
"""
import csv
from runtime import OUT, HDFS_BASE, MODE, RUN_DIR
from datetime import datetime
from pyspark.sql import SparkSession

HDFS = "hdfs://namenode:8020"
RATIO_CUTOFF = 0.75
MIN_PEERS = 10
N_TIERS = 4

spark = (SparkSession.builder.appName("step5_league_strength")
         .config("spark.executorEnv.HADOOP_USER_NAME", "hadoop")
         .config("spark.sql.extensions",
                 "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.fc", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.fc.type", "hadoop")
         .config("spark.sql.catalog.fc.warehouse", HDFS_BASE + "/warehouse")
         .config("spark.sql.adaptive.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print(f"Step 5 run at {datetime.now():%Y-%m-%d %H:%M}")


def save_csv(df, name):
    rows = df.collect()
    with open(f"{OUT}/{name}", "w", newline="", encoding="utf-8-sig") as fh:
        w = csv.writer(fh)
        w.writerow(df.columns)
        w.writerows([list(r) for r in rows])
    print(f"Saved outputs/tables/{name} ({len(rows)} rows)")


#1: League strength tiers
print("\n===== 1. League strength (full leagues only) =====")
strength = spark.sql(f"""
    SELECT league_id, league, n_clubs, n_players, avg_overall, median_value_m,
           NTILE({N_TIERS}) OVER (ORDER BY avg_overall DESC) AS tier,
           RANK() OVER (ORDER BY avg_overall DESC) AS strength_rank
    FROM fc.run.leagues WHERE NOT partial_league
""")
strength.writeTo("fc.run.league_strength").create()
ls = spark.table("fc.run.league_strength")
ls.orderBy("strength_rank").show(40, truncate=False)
save_csv(ls.orderBy("strength_rank"), "step5_league_tiers.csv")

spark.sql("""
    SELECT tier, COUNT(*) AS leagues, SUM(n_players) AS players,
           ROUND(MIN(avg_overall), 2) AS min_avg_overall, ROUND(MAX(avg_overall), 2) AS max_avg_overall,
           ROUND(AVG(median_value_m), 2) AS avg_league_median_value_m
    FROM fc.run.league_strength GROUP BY tier ORDER BY tier
""").show()

#2: Version B: peers in same tier
print("===== 2. Version B: peers also in the same league tier =====")
spark.sql("""
    CREATE OR REPLACE TEMP VIEW pt AS
    SELECT p.*, s.tier FROM fc.run.players p JOIN fc.run.league_strength s ON p.league_id = s.league_id
""")
spark.sql("""
    CREATE OR REPLACE TEMP VIEW expanded AS
    SELECT player_id, archetype, tier, overall_rating + d_o AS o, age + d_a AS a
    FROM pt
    LATERAL VIEW EXPLODE(SEQUENCE(-2, 2)) t1 AS d_o
    LATERAL VIEW EXPLODE(SEQUENCE(-2, 2)) t2 AS d_a
""")
spark.sql(f"""
    SELECT p.player_id, p.tier,
           COALESCE(s.n_peers, 0) AS n_peers_b,
           s.peer_median_value AS peer_median_value_b,
           ROUND(p.value_eur / s.peer_median_value, 3) AS value_ratio_b,
           COALESCE(s.n_peers, 0) >= {MIN_PEERS}
             AND p.value_eur / s.peer_median_value < {RATIO_CUTOFF} AS undervalued_b
    FROM pt p
    LEFT JOIN (
        SELECT e.player_id, COUNT(*) AS n_peers, PERCENTILE_APPROX(q.value_eur, 0.5) AS peer_median_value
        FROM expanded e JOIN pt q
          ON q.archetype = e.archetype AND q.tier = e.tier
         AND q.overall_rating = e.o AND q.age = e.a AND q.player_id <> e.player_id
        GROUP BY e.player_id) s
      ON p.player_id = s.player_id
""").writeTo("fc.run.valuation_league").create()

# both versions side by side, same players (10+ peers in both)
spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW ab AS
    SELECT v.player_id, v.name, v.age, v.archetype, v.overall_rating, v.potential,
           ROUND(v.value_eur / 1e6, 2) AS value_m, v.club_name, v.league, b.tier,
           v.value_ratio AS ratio_a, b.value_ratio_b AS ratio_b,
           v.undervalued AS under_a, b.undervalued_b AS under_b,
           CASE WHEN v.undervalued AND b.undervalued_b THEN 'kept'
                WHEN v.undervalued THEN 'dropped'
                WHEN b.undervalued_b THEN 'new' ELSE 'neither' END AS status
    FROM fc.run.valuation v JOIN fc.run.valuation_league b ON v.player_id = b.player_id
    WHERE v.n_peers >= {MIN_PEERS} AND b.n_peers_b >= {MIN_PEERS}
""")
spark.table("ab").cache()

#3: Compare the versions
print("===== 3. Version A vs Version B =====")
comp = spark.sql("""
    WITH r AS (
      SELECT ratio_a, ratio_b,
             PERCENT_RANK() OVER (ORDER BY ratio_a) AS rank_a,
             PERCENT_RANK() OVER (ORDER BY ratio_b) AS rank_b
      FROM ab)
    SELECT (SELECT COUNT(*) FROM ab) AS players_compared,
           (SELECT SUM(CASE WHEN under_a THEN 1 ELSE 0 END) FROM ab) AS flagged_a,
           (SELECT SUM(CASE WHEN under_b THEN 1 ELSE 0 END) FROM ab) AS flagged_b,
           (SELECT SUM(CASE WHEN status = 'kept' THEN 1 ELSE 0 END) FROM ab) AS flagged_both,
           ROUND((SELECT SUM(CASE WHEN status = 'kept' THEN 1 ELSE 0 END) FROM ab) /
                 (SELECT SUM(CASE WHEN under_a OR under_b THEN 1 ELSE 0 END) FROM ab), 3) AS overlap_jaccard,
           ROUND(CORR(rank_a, rank_b), 3) AS rank_correlation_spearman
    FROM r
""")
comp.show(truncate=False)
save_csv(comp, "step5_version_comparison.csv")

status = spark.sql("SELECT status, COUNT(*) AS players FROM ab GROUP BY status ORDER BY status")
status.show()
save_csv(status, "step5_status_counts.csv")

print("Share undervalued by league tier (1 = strongest), Version A vs B:")
by_tier = spark.sql("""
    SELECT tier, COUNT(*) AS players,
           ROUND(100 * AVG(CASE WHEN under_a THEN 1 ELSE 0 END), 1) AS pct_under_a,
           ROUND(100 * AVG(CASE WHEN under_b THEN 1 ELSE 0 END), 1) AS pct_under_b,
           ROUND(PERCENTILE_APPROX(ratio_a, 0.5), 3) AS median_ratio_a,
           ROUND(PERCENTILE_APPROX(ratio_b, 0.5), 3) AS median_ratio_b
    FROM ab GROUP BY tier ORDER BY tier
""")
by_tier.show()
save_csv(by_tier, "step5_by_tier.csv")

print("Average age / potential of each status group:")
spark.sql("""
    SELECT status, COUNT(*) AS players, ROUND(AVG(age), 1) AS avg_age,
           ROUND(AVG(overall_rating), 1) AS avg_overall, ROUND(AVG(potential), 1) AS avg_potential,
           ROUND(AVG(tier), 2) AS avg_tier
    FROM ab GROUP BY status ORDER BY status
""").show()

#4: Example players
cols = "name, age, archetype, overall_rating, potential, value_m, ratio_a, ratio_b, tier, club_name, league"
for st, title in [("kept", "Undervalued in BOTH versions (robust)"),
                  ("dropped", "DROPPED: cheap only because of their league"),
                  ("new", "NEW: cheap even compared with same-tier peers")]:
    print(f"===== {title} (highest overall) =====")
    d = spark.sql(f"SELECT {cols} FROM ab WHERE status = '{st}' ORDER BY overall_rating DESC, ratio_b ASC")
    d.show(15, truncate=False)
    save_csv(d, f"step5_{st}.csv")

save_csv(spark.sql("SELECT player_id, name, age, archetype, tier, league, ratio_a, ratio_b, status FROM ab"),
         "step5_ratios.csv")
spark.stop()
