"""
DS8003 Final Project - Step 4: Identifying undervalued players (Finding 2)
Tools: Iceberg (reads players, writes valuation table), Spark SQL (peer groups, window/percentiles)

Definition (from the proposal, thresholds fixed after exploring the data):
  Peers of a player = other players with the SAME archetype, overall rating within +/-2,
                      and age within +/-2.
  value_ratio       = player value / median value of their peers
  Undervalued       = value_ratio < 0.75 (roughly the cheapest 5% relative to comparable players;
                      a first run with 0.5 flagged only 3 players, because EA values sit in a
                      narrow band: 90% of players are between 0.75 and 1.3 of their peers' median)
                      AND at least 10 peers (so the median is reliable)

How the peer join is done efficiently: each player is expanded into the 5 x 5 (overall, age)
combinations around them, then joined on exact (archetype, overall, age). This avoids comparing
every player with every other player.

Iceberg table: fc.run.valuation (one row per player)
Outputs:
  outputs/tables/step4_threshold_sensitivity.csv - how many players are flagged at each cut-off
  outputs/tables/step4_undervalued_vs_peers.csv  - how undervalued players differ from their peers
  outputs/tables/step4_by_league.csv             - share of undervalued players per league
  outputs/tables/step4_by_archetype.csv          - share of undervalued players per archetype
  outputs/tables/step4_top_undervalued.csv       - best undervalued players (highest overall)
  outputs/tables/step4_valuation.csv             - full valuation table (for charts)
"""
import csv
from runtime import OUT, HDFS_BASE, MODE, RUN_DIR
from datetime import datetime
from pyspark.sql import SparkSession

HDFS = "hdfs://namenode:8020"
RATIO_CUTOFF = 0.75   # first run used 0.5 -> only 3 players; EA values sit in a narrow band (p05 = 0.75)
MIN_PEERS = 10

spark = (SparkSession.builder.appName("step4_undervalued")
         .config("spark.executorEnv.HADOOP_USER_NAME", "hadoop")
         .config("spark.sql.extensions",
                 "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.fc", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.fc.type", "hadoop")
         .config("spark.sql.catalog.fc.warehouse", HDFS_BASE + "/warehouse")
         .config("spark.sql.adaptive.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print(f"Step 4 run at {datetime.now():%Y-%m-%d %H:%M}")


def save_csv(df, name):
    rows = df.collect()
    with open(f"{OUT}/{name}", "w", newline="", encoding="utf-8-sig") as fh:
        w = csv.writer(fh)
        w.writerow(df.columns)
        w.writerows([list(r) for r in rows])
    print(f"Saved outputs/tables/{name} ({len(rows)} rows)")


#1: Peer groups
print("\n===== 1. Peer groups (same archetype, overall +/-2, age +/-2) =====")
spark.sql("""
    CREATE OR REPLACE TEMP VIEW expanded AS
    SELECT p.player_id, p.archetype, p.overall_rating + d_o AS o, p.age + d_a AS a
    FROM fc.run.players p
    LATERAL VIEW EXPLODE(SEQUENCE(-2, 2)) t1 AS d_o
    LATERAL VIEW EXPLODE(SEQUENCE(-2, 2)) t2 AS d_a
""")
spark.sql("""
    CREATE OR REPLACE TEMP VIEW peer_stats AS
    SELECT e.player_id,
           COUNT(*) AS n_peers,
           PERCENTILE_APPROX(q.value_eur, 0.5) AS peer_median_value,
           AVG(q.potential) AS peer_avg_potential,
           AVG(q.potential - q.overall_rating) AS peer_avg_growth
    FROM expanded e
    JOIN fc.run.players q
      ON q.archetype = e.archetype AND q.overall_rating = e.o AND q.age = e.a
     AND q.player_id <> e.player_id
    GROUP BY e.player_id
""")
valuation = spark.sql(f"""
    SELECT p.player_id, p.name, p.age, p.position_group, p.best_position, p.archetype,
           p.overall_rating, p.potential, p.potential - p.overall_rating AS growth,
           p.value_eur, p.club_name, p.league_id, p.league,
           COALESCE(s.n_peers, 0) AS n_peers,
           s.peer_median_value,
           ROUND(s.peer_avg_potential, 2) AS peer_avg_potential,
           ROUND(s.peer_avg_growth, 2) AS peer_avg_growth,
           ROUND(p.value_eur / s.peer_median_value, 3) AS value_ratio,
           COALESCE(s.n_peers, 0) >= {MIN_PEERS}
             AND p.value_eur / s.peer_median_value < {RATIO_CUTOFF} AS undervalued
    FROM fc.run.players p
    LEFT JOIN peer_stats s ON p.player_id = s.player_id
""")
valuation.writeTo("fc.run.valuation").create()
v = spark.table("fc.run.valuation").cache()
v.createOrReplaceTempView("v")

spark.sql(f"""
    SELECT COUNT(*) AS players,
           SUM(CASE WHEN n_peers >= {MIN_PEERS} THEN 1 ELSE 0 END) AS with_enough_peers,
           PERCENTILE_APPROX(n_peers, 0.5) AS median_peers,
           MIN(n_peers) AS min_peers, MAX(n_peers) AS max_peers,
           SUM(CASE WHEN undervalued THEN 1 ELSE 0 END) AS undervalued
    FROM v
""").show()

#2: Threshold sensitivity
print("===== 2. How many players are flagged at different cut-offs =====")
sens = spark.sql(f"""
    SELECT cutoff,
           SUM(CASE WHEN n_peers >= {MIN_PEERS} AND value_eur / peer_median_value < cutoff THEN 1 ELSE 0 END) AS flagged,
           ROUND(100 * SUM(CASE WHEN n_peers >= {MIN_PEERS} AND value_eur / peer_median_value < cutoff THEN 1 ELSE 0 END)
                 / SUM(CASE WHEN n_peers >= {MIN_PEERS} THEN 1 ELSE 0 END), 2) AS pct_of_eligible
    FROM v CROSS JOIN (SELECT EXPLODE(ARRAY(0.5, 0.6, 0.7, 0.75, 0.8)) AS cutoff)
    GROUP BY cutoff ORDER BY cutoff
""")
sens.show()
save_csv(sens, "step4_threshold_sensitivity.csv")

print("Distribution of value_ratio (players with enough peers):")
spark.sql(f"""
    SELECT PERCENTILE_APPROX(value_ratio, ARRAY(0.05, 0.25, 0.5, 0.75, 0.95)) AS p05_p25_p50_p75_p95
    FROM v WHERE n_peers >= {MIN_PEERS}
""").show(truncate=False)

#3: Why are they cheap?
print("===== 3. Undervalued players vs. their peers =====")
vs = spark.sql(f"""
    SELECT undervalued, COUNT(*) AS players,
           ROUND(AVG(value_ratio), 3) AS avg_value_ratio,
           ROUND(AVG(potential - peer_avg_potential), 2) AS potential_vs_peers,
           ROUND(AVG(growth - peer_avg_growth), 2) AS growth_vs_peers,
           ROUND(AVG(age), 1) AS avg_age,
           ROUND(AVG(overall_rating), 1) AS avg_overall,
           ROUND(PERCENTILE_APPROX(value_eur, 0.5) / 1e6, 2) AS median_value_m
    FROM v WHERE n_peers >= {MIN_PEERS}
    GROUP BY undervalued ORDER BY undervalued
""")
vs.show(truncate=False)
save_csv(vs, "step4_undervalued_vs_peers.csv")

print("Share of undervalued players by league (leagues with 100+ eligible players):")
by_league = spark.sql(f"""
    SELECT v.league, l.avg_overall AS league_avg_overall, l.partial_league,
           COUNT(*) AS eligible,
           SUM(CASE WHEN undervalued THEN 1 ELSE 0 END) AS undervalued,
           ROUND(100 * AVG(CASE WHEN undervalued THEN 1 ELSE 0 END), 1) AS pct_undervalued,
           ROUND(PERCENTILE_APPROX(value_ratio, 0.5), 3) AS median_value_ratio
    FROM v JOIN fc.run.leagues l ON v.league_id = l.league_id
    WHERE n_peers >= {MIN_PEERS}
    GROUP BY v.league, l.avg_overall, l.partial_league
    HAVING COUNT(*) >= 100
    ORDER BY pct_undervalued DESC
""")
by_league.show(60, truncate=False)
save_csv(by_league, "step4_by_league.csv")

print("Correlation between league average overall and median value_ratio:",
      round(by_league.stat.corr("league_avg_overall", "median_value_ratio"), 3))

print("\nShare of undervalued players by archetype:")
by_arch = spark.sql(f"""
    SELECT archetype, COUNT(*) AS eligible,
           SUM(CASE WHEN undervalued THEN 1 ELSE 0 END) AS undervalued,
           ROUND(100 * AVG(CASE WHEN undervalued THEN 1 ELSE 0 END), 1) AS pct_undervalued
    FROM v WHERE n_peers >= {MIN_PEERS}
    GROUP BY archetype ORDER BY archetype
""")
by_arch.show()
save_csv(by_arch, "step4_by_archetype.csv")

#4: Top undervalued players
print("===== 4. Best undervalued players (highest overall) =====")
top = spark.sql("""
    SELECT name, age, best_position, archetype, overall_rating, potential,
           ROUND(value_eur / 1e6, 2) AS value_m,
           ROUND(peer_median_value / 1e6, 2) AS peer_median_m,
           value_ratio, n_peers, club_name, league
    FROM v WHERE undervalued
    ORDER BY overall_rating DESC, value_ratio ASC
    LIMIT 25
""")
top.show(25, truncate=False)
save_csv(top, "step4_top_undervalued.csv")

save_csv(v.select("player_id", "name", "age", "archetype", "position_group", "overall_rating",
                  "potential", "value_eur", "peer_median_value", "value_ratio", "n_peers",
                  "undervalued", "league_id", "league"),
         "step4_valuation.csv")

spark.stop()
