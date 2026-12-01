"""
DS8003 Final Project - Step 2: Clean the data, write Iceberg tables, produce data statistics
Tools: HDFS (reads raw file, stores Iceberg tables), Spark SQL (cleaning, statistics), Iceberg

Iceberg tables (catalog fc, stored at hdfs://namenode:8020/football/original_validation/eve_actual_20261130/warehouse):
  fc.run.players  - cleaned outfield players, partitioned by league_id
  fc.run.leagues  - one row per league with size and a 'partial league' flag

Outputs:
  outputs/tables/step2_cleaning_funnel.csv   - rows removed by each rule
  outputs/tables/step2_summary_stats.csv     - count/mean/std/min/quartiles/max of numeric columns
  outputs/tables/step2_stats_by_position.csv - averages by position group
  outputs/tables/step2_leagues.csv           - league table
  outputs/tables/step2_players_sample.csv    - first 50 cleaned rows
"""
import csv
from runtime import OUT, HDFS_BASE, MODE, RUN_DIR
from datetime import datetime
from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://namenode:8020"
RAW_CSV = HDFS_BASE + "/raw/source.csv"
SNAPSHOT_DATE = "2025-07-17"   # dataset 'version' date-ages are calculated at this date
MIN_CLUBS = 8                   # leagues with fewer clubs are flagged as partial

spark = (SparkSession.builder.appName("step2_clean_iceberg")
         .config("spark.executorEnv.HADOOP_USER_NAME", "hadoop")
         .config("spark.sql.extensions",
                 "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.fc", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.fc.type", "hadoop")
         .config("spark.sql.catalog.fc.warehouse", HDFS_BASE + "/warehouse")
         .config("spark.sql.adaptive.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print(f"Step 2 run at {datetime.now():%Y-%m-%d %H:%M}")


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

POSITION_GROUP = {"CB": "DEF", "RB": "DEF", "LB": "DEF", "RWB": "DEF", "LWB": "DEF",
                  "CDM": "MID", "CM": "MID", "CAM": "MID", "RM": "MID", "LM": "MID",
                  "ST": "FWD", "CF": "FWD", "RW": "FWD", "LW": "FWD", "GK": "GK"}

# Leagues that share a name with another league get the country added (from Step 1b)
LEAGUE_COUNTRY = {19: "Germany", 80: "Austria", 13: "England", 332: "Ukraine",
                  4: "Belgium", 350: "Saudi Arabia", 2013: "UAE",
                  2012: "China", 189: "Switzerland", 2149: "India", 63: "Greece",
                  31: "Italy", 2018: "Ecuador", 335: "Chile", 2019: "Venezuela"}

#1: Load from HDFS
raw = (spark.read.option("header", True).option("inferSchema", True)
       .option("multiLine", True).option("escape", '"').csv(RAW_CSV))
funnel = [("Raw rows", raw.count())]

#2: Cleaning rules
print("\n===== 1. Cleaning =====")
df = raw.dropDuplicates()
funnel.append(("Remove exact duplicate rows", df.count()))

df = df.where(F.col("club_league_id").isNotNull())
funnel.append(("Remove players with no league", df.count()))

pos_map = F.create_map(*[F.lit(x) for kv in POSITION_GROUP.items() for x in kv])
df = df.withColumn("position_group", pos_map[F.col("best_position")])
df = df.where(F.col("position_group") != "GK")
funnel.append(("Remove goalkeepers", df.count()))

# Decimal arithmetic keeps 4.1M exactly 4,100,000 euros.
from money import euro_amount
df = df.withColumn("_exact_euros", euro_amount(F.col("value")))
invalid = df.where(F.col("_exact_euros").isNull() |
                   (F.col("_exact_euros") != F.floor(F.col("_exact_euros"))))
if invalid.limit(1).count():
    raise ValueError("Unrecognized or fractional-euro value: inspect source, do not silently drop")
df = df.withColumn("value_eur", F.col("_exact_euros").cast("long")).drop("_exact_euros")
df = df.where(F.col("value_eur") > 0)
funnel.append(("Remove players with value of 0", df.count()))

df = (df.withColumn("dob", F.to_date("dob"))
        .withColumn("age", F.floor(F.months_between(F.lit(SNAPSHOT_DATE), F.col("dob")) / 12).cast("int"))
        .withColumn("league_id", F.col("club_league_id").cast("int")))
country = F.create_map(*[F.lit(x) for kv in LEAGUE_COUNTRY.items() for x in kv])
df = df.withColumn("league",
                   F.when(country[F.col("league_id")].isNotNull(),
                          F.concat(F.col("club_league_name"), F.lit(" ("), country[F.col("league_id")], F.lit(")")))
                    .otherwise(F.col("club_league_name")))
df = df.withColumn("player_id", F.concat_ws("_", "player_slug", F.date_format("dob", "yyyyMMdd")))

# keep only the columns chosen in Step 1
cols = (["player_id", "player_slug", "name", "age", "dob", "height_cm", "weight_kg",
         "best_position", "position_group", "overall_rating", "potential", "value_eur",
         "club_name", "league_id", "league"] + SKILLS)
players = df.select(*[F.col(c).cast("int") if c in SKILLS + ["height_cm", "weight_kg", "overall_rating", "potential"]
                      else F.col(c) for c in cols])

missing_any = players.where(" OR ".join(f"{c} IS NULL" for c in cols)).count()
players = players.dropna()
funnel.append(("Remove rows with missing values in used columns", players.count()))
players.cache()
assert players.select("player_id").distinct().count() == players.count(), "Duplicate player IDs"

n_ids = players.select("player_id").distinct().count()
print(f"Rows with a missing value in a used column: {missing_any}")
print(f"player_id unique? {n_ids == players.count()}  ({n_ids:,} ids)")

funnel_df = spark.createDataFrame(
    [(i + 1, step, rows, (funnel[i - 1][1] - rows) if i else 0) for i, (step, rows) in enumerate(funnel)],
    ["step", "rule", "rows_remaining", "rows_removed"])
funnel_df.show(truncate=False)
save_csv(funnel_df, "step2_cleaning_funnel.csv")

#3: Iceberg: players table
print("\n===== 2. Iceberg table fc.run.players =====")
spark.sql("CREATE NAMESPACE IF NOT EXISTS fc.run")
players.writeTo("fc.run.players").partitionedBy(F.col("league_id")).create()
spark.sql("SELECT COUNT(*) AS rows FROM fc.run.players").show()
print("Partitions (first 10 of", spark.sql("SELECT * FROM fc.run.players.partitions").count(), "):")
spark.sql("SELECT partition, record_count, file_count FROM fc.run.players.partitions "
          "ORDER BY record_count DESC").show(10, truncate=False)
spark.sql("SELECT snapshot_id, committed_at, operation FROM fc.run.players.snapshots").show(truncate=False)

#4: Iceberg: leagues table
print("\n===== 3. Iceberg table fc.run.leagues =====")
leagues = spark.sql(f"""
    SELECT league_id, league,
           COUNT(DISTINCT club_name) AS n_clubs,
           COUNT(*) AS n_players,
           ROUND(AVG(overall_rating), 2) AS avg_overall,
           ROUND(PERCENTILE_APPROX(value_eur, 0.5) / 1e6, 2) AS median_value_m,
           COUNT(DISTINCT club_name) < {MIN_CLUBS} AS partial_league
    FROM fc.run.players
    GROUP BY league_id, league
    ORDER BY avg_overall DESC
""")
leagues.writeTo("fc.run.leagues").create()
leagues.show(60, truncate=False)
save_csv(leagues, "step2_leagues.csv")
print("Partial leagues (fewer than", MIN_CLUBS, "clubs):")
spark.sql("SELECT league, n_clubs, n_players FROM fc.run.leagues WHERE partial_league").show(truncate=False)

#5: Data statistics (for the report)
print("\n===== 4. Data statistics =====")
stat_cols = ["age", "height_cm", "weight_kg", "overall_rating", "potential", "value_eur"] + SKILLS
summary = players.select(stat_cols).summary("count", "mean", "stddev", "min", "25%", "50%", "75%", "max")
summary.select("summary", *stat_cols[:6]).show(truncate=False)
save_csv(summary, "step2_summary_stats.csv")

by_pos = spark.sql("""
    SELECT position_group, COUNT(*) AS players,
           ROUND(AVG(age), 1) AS avg_age,
           ROUND(AVG(overall_rating), 1) AS avg_overall,
           ROUND(AVG(potential), 1) AS avg_potential,
           ROUND(PERCENTILE_APPROX(value_eur, 0.5) / 1e6, 2) AS median_value_m,
           ROUND(MAX(value_eur) / 1e6, 1) AS max_value_m
    FROM fc.run.players GROUP BY position_group ORDER BY position_group
""")
by_pos.show()
save_csv(by_pos, "step2_stats_by_position.csv")

print("Most valuable players:")
spark.sql("""SELECT name, age, best_position, overall_rating, potential,
                    ROUND(value_eur / 1e6, 1) AS value_m, club_name, league
             FROM fc.run.players ORDER BY value_eur DESC LIMIT 10""").show(truncate=False)

save_csv(spark.table("fc.run.players").orderBy("player_id").limit(50), "step2_players_sample.csv")
spark.stop()
