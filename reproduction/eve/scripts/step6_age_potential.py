"""
DS8003 Final Project - Step 6: Age, potential and recruitment value (Finding 4)
Tools: Iceberg (reads players, valuation_league, league_strength), Spark SQL,
       Spark MLlib LinearRegression (extra tool, outside the 4 course tools)

Questions:
  1. How do ability, potential, growth room and value change with age?
  2. At the same current ability, how much more are younger players worth?
  3. Is it cheaper to buy FUTURE ability (a young player who will reach rating X)
     than CURRENT ability (a player rated X now)?
  4. Holding everything else equal, how much does each factor add to value? (regression)
  5. Who are the best young prospects (cheap vs same-tier peers, high potential)?

Uses the tier-aware valuation (Version B from Step 5), so only players in full leagues.

Outputs:
  outputs/tables/step6_age_bands.csv
  outputs/tables/step6_value_by_age_and_ability.csv
  outputs/tables/step6_future_vs_current.csv
  outputs/tables/step6_regression.csv
  outputs/tables/step6_prospects.csv
  outputs/tables/step6_players.csv              - per-player data for charts
"""
import csv
from runtime import OUT, HDFS_BASE, MODE, RUN_DIR
import math
from datetime import datetime
from pyspark.sql import SparkSession, functions as F
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression

HDFS = "hdfs://namenode:8020"
MIN_PEERS = 10

spark = (SparkSession.builder.appName("step6_age_potential")
         .config("spark.executorEnv.HADOOP_USER_NAME", "hadoop")
         .config("spark.sql.extensions",
                 "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.fc", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.fc.type", "hadoop")
         .config("spark.sql.catalog.fc.warehouse", HDFS_BASE + "/warehouse")
         .config("spark.sql.adaptive.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print(f"Step 6 run at {datetime.now():%Y-%m-%d %H:%M}")


def save_csv(df, name):
    rows = df.collect()
    with open(f"{OUT}/{name}", "w", newline="", encoding="utf-8-sig") as fh:
        w = csv.writer(fh)
        w.writerow(df.columns)
        w.writerows([list(r) for r in rows])
    print(f"Saved outputs/tables/{name} ({len(rows)} rows)")


spark.sql("""
    CREATE OR REPLACE TEMP VIEW pa AS
    SELECT p.player_id, p.name, p.age, p.archetype, p.best_position, p.overall_rating, p.potential,
           p.potential - p.overall_rating AS growth, p.value_eur, p.club_name, p.league,
           s.tier, s.avg_overall AS league_avg_overall,
           b.value_ratio_b, b.undervalued_b, b.n_peers_b,
           CASE WHEN p.age <= 20 THEN '1: 20 or under'
                WHEN p.age <= 23 THEN '2: 21-23'
                WHEN p.age <= 26 THEN '3: 24-26'
                WHEN p.age <= 29 THEN '4: 27-29'
                WHEN p.age <= 32 THEN '5: 30-32'
                ELSE '6: 33+' END AS age_band
    FROM fc.run.players p
    JOIN fc.run.league_strength s ON p.league_id = s.league_id
    JOIN fc.run.valuation_league b ON p.player_id = b.player_id
""")
print("Players in full leagues:", spark.table("pa").count())

#1: Age bands
print("\n===== 1. Profile by age band =====")
bands = spark.sql(f"""
    SELECT age_band, COUNT(*) AS players,
           ROUND(AVG(overall_rating), 1) AS avg_overall,
           ROUND(AVG(potential), 1) AS avg_potential,
           ROUND(AVG(growth), 1) AS avg_growth,
           ROUND(PERCENTILE_APPROX(value_eur, 0.5) / 1e6, 2) AS median_value_m,
           ROUND(PERCENTILE_APPROX(value_eur / overall_rating, 0.5) / 1e3, 1) AS median_value_per_overall_k,
           ROUND(PERCENTILE_APPROX(CASE WHEN n_peers_b >= {MIN_PEERS} THEN value_ratio_b END, 0.5), 3) AS median_value_ratio_b,
           ROUND(100 * SUM(CASE WHEN undervalued_b THEN 1 ELSE 0 END)
                 / SUM(CASE WHEN n_peers_b >= {MIN_PEERS} THEN 1 ELSE 0 END), 1) AS pct_undervalued_b
    FROM pa GROUP BY age_band ORDER BY age_band
""")
bands.show(truncate=False)
save_csv(bands, "step6_age_bands.csv")

#2: Same ability, different age
print("===== 2. Median value (EUR M) by age band at the same ability =====")
by_age_ab = spark.sql("""
    SELECT CASE WHEN overall_rating BETWEEN 60 AND 64 THEN '60-64'
                WHEN overall_rating BETWEEN 65 AND 69 THEN '65-69'
                WHEN overall_rating BETWEEN 70 AND 74 THEN '70-74'
                WHEN overall_rating BETWEEN 75 AND 79 THEN '75-79' END AS overall_band,
           age_band, COUNT(*) AS players,
           ROUND(PERCENTILE_APPROX(value_eur, 0.5) / 1e6, 2) AS median_value_m
    FROM pa WHERE overall_rating BETWEEN 60 AND 79
    GROUP BY 1, 2 HAVING COUNT(*) >= 10 ORDER BY 1, 2
""")
by_age_ab.groupBy("overall_band").pivot("age_band").agg(F.first("median_value_m")) \
    .orderBy("overall_band").show(truncate=False)
save_csv(by_age_ab, "step6_value_by_age_and_ability.csv")

#3: Future vs current ability
print("===== 3. Buying future ability vs current ability =====")
print("current_price = median value of players rated X now")
print("future_price  = median value of players aged 21 or under with potential X")
fvc = spark.sql("""
    WITH cur AS (SELECT overall_rating AS x, COUNT(*) AS n_current,
                        PERCENTILE_APPROX(value_eur, 0.5) AS current_price
                 FROM pa GROUP BY overall_rating),
         fut AS (SELECT potential AS x, COUNT(*) AS n_young,
                        ROUND(AVG(overall_rating), 1) AS young_avg_overall_now,
                        PERCENTILE_APPROX(value_eur, 0.5) AS future_price
                 FROM pa WHERE age <= 21 GROUP BY potential)
    SELECT cur.x AS rating, n_current, n_young, young_avg_overall_now,
           ROUND(current_price / 1e6, 2) AS current_price_m,
           ROUND(future_price / 1e6, 2) AS future_price_m,
           ROUND(future_price / current_price, 2) AS future_as_share_of_current
    FROM cur JOIN fut ON cur.x = fut.x
    WHERE cur.x BETWEEN 68 AND 88 AND n_current >= 5 AND n_young >= 5
    ORDER BY rating
""")
fvc.show(30, truncate=False)
save_csv(fvc, "step6_future_vs_current.csv")

#4: Regression
print("===== 4. Regression: log(value) ~ overall + potential + age + age^2 + league strength =====")
reg_df = (spark.table("pa")
          .withColumn("log_value", F.log("value_eur"))
          .withColumn("age_sq", F.col("age") * F.col("age")))
feats = ["overall_rating", "potential", "age", "age_sq", "league_avg_overall"]
data = VectorAssembler(inputCols=feats, outputCol="features").transform(reg_df)
model = LinearRegression(featuresCol="features", labelCol="log_value").fit(data)
summ = model.summary
print(f"R-squared: {summ.r2:.3f}   RMSE (log scale): {summ.rootMeanSquaredError:.3f}   n = {summ.numInstances}")

rows = []
for name, coef, p in zip(feats, model.coefficients, summ.pValues[:-1]):
    rows.append((name, round(float(coef), 4), round(100 * (math.exp(coef) - 1), 1), float(p)))
rows.append(("intercept", round(float(model.intercept), 4), None, float(summ.pValues[-1])))
reg = spark.createDataFrame(rows, "term STRING, coefficient DOUBLE, pct_change_per_unit DOUBLE, p_value DOUBLE")
reg.show(truncate=False)
save_csv(reg, "step6_regression.csv")

b_age, b_age2 = model.coefficients[2], model.coefficients[3]
for a in (20, 24, 28, 32, 34):
    print(f"  Effect of one more year at age {a}: {100 * (math.exp(b_age + b_age2 * (2 * a + 1)) - 1):+.1f}% value")

#5: Prospects
print("\n===== 5. Best young prospects (age <= 23, potential >= 78, cheapest vs same-tier peers) =====")
pros = spark.sql(f"""
    SELECT name, age, best_position, archetype, overall_rating, potential, growth,
           ROUND(value_eur / 1e6, 2) AS value_m, value_ratio_b, undervalued_b, tier, club_name, league
    FROM pa
    WHERE age <= 23 AND potential >= 78 AND n_peers_b >= {MIN_PEERS}
    ORDER BY value_ratio_b ASC, potential DESC
""")
print("Young (<=23) players flagged undervalued (Version B):",
      spark.sql(f"SELECT COUNT(*) FROM pa WHERE age <= 23 AND undervalued_b").first()[0])
pros.show(20, truncate=False)
save_csv(pros.limit(50), "step6_prospects.csv")

save_csv(spark.sql("""SELECT player_id, name, age, age_band, overall_rating, potential, growth,
                             value_eur, value_ratio_b, undervalued_b, tier FROM pa"""),
         "step6_players.csv")
spark.stop()
