"""Describe the recruitment pool using a pinned Iceberg snapshot; no data writes.

Run through infra/stack.sh and redirect stdout to reports/recruitment_pool.txt.
Only small aggregate tables are collected to the driver for display.
"""

import argparse
import hashlib
from functools import reduce
from operator import or_
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


TABLE = "football.recruitment.players"
COLUMNS = [
    "player_id", "snapshot_date", "positions_list", "is_goalkeeper",
    "position_review_needed", "age_at_snapshot", "overall_rating", "potential",
    "potential_gap", "value_eur", "has_club", "club_id", "club_league_id",
    "contract_before_snapshot",
]
METRICS = ["age_at_snapshot", "overall_rating", "potential", "potential_gap", "value_eur"]
# Upper bounds are exclusive. These are descriptive bands, not selection rules.
BANDS = {
    "age_at_snapshot": [(21, "Under 21"), (25, "21-24"), (29, "25-28"),
                        (33, "29-32"), (None, "33+")],
    "overall_rating": [(60, "Below 60"), (70, "60-69"), (80, "70-79"),
                       (85, "80-84"), (None, "85+")],
    "value_eur": [(1_000_000, "0 < EUR < 1M"), (5_000_000, "1M <= EUR < 5M"),
                  (20_000_000, "5M <= EUR < 20M"), (50_000_000, "20M <= EUR < 50M"),
                  (None, "EUR >= 50M")],
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def count_if(condition):
    return F.count(F.when(condition, 1))


def print_table(headers, records):
    rows = [[str(value) if value is not None else "NA" for value in row] for row in records]
    widths = [max([len(header)] + [len(row[i]) for row in rows])
              for i, header in enumerate(headers)]
    print("  ".join(header.ljust(width) for header, width in zip(headers, widths)))
    print("  ".join("-" * width for width in widths))
    for row in rows:
        print("  ".join(value.ljust(width) for value, width in zip(row, widths)))
    print()


def validate(players):
    required = [c for c in COLUMNS if c not in {
        "value_eur", "club_id", "club_league_id", "contract_before_snapshot"
    }]
    bad_core = reduce(or_, [F.col(c).isNull() for c in required])
    bad_core = (bad_core | (F.trim("player_id") == "")
                | (F.size("positions_list") == 0)
                | F.exists("positions_list", lambda p: p.isNull() | (F.trim(p) == ""))
                | ~F.col("age_at_snapshot").between(0, 100)
                | ~F.col("overall_rating").between(0, 99)
                | ~F.col("potential").between(0, 99)
                | (F.col("potential_gap") != F.col("potential") - F.col("overall_rating"))
                | (F.col("potential_gap") < 0)
                | ~F.col("is_goalkeeper").eqNullSafe(F.array_contains("positions_list", "GK"))
                | ~F.col("has_club").eqNullSafe(F.col("club_id").isNotNull()))
    check = players.agg(
        F.count("*").alias("rows"),
        F.countDistinct("player_id", "snapshot_date").alias("keys"),
        F.countDistinct("snapshot_date").alias("dates"),
        F.min("snapshot_date").alias("date"),
        count_if(bad_core).alias("bad_core"),
        count_if(F.col("value_eur") < 0).alias("negative_values"),
        F.countDistinct("club_id").alias("clubs"),
        F.countDistinct("club_league_id").alias("leagues"),
    ).first()
    require(check.rows > 0, "The table is empty.")
    require(check.dates == 1, "Select one source snapshot date before comparing players.")
    require(check.bad_core == 0, "Missing or inconsistent core analysis fields.")
    require(check.keys == check.rows, "Duplicate player/snapshot keys.")
    require(check.negative_values == 0, "Negative values require review.")
    return check


def cohort_counts(players):
    return players.groupBy("cohort").agg(
        F.count("*").alias("players"),
        count_if(F.col("value_eur") > 0).alias("positive"),
        count_if(F.col("value_eur") == 0).alias("zero"),
        count_if(F.col("value_eur").isNull()).alias("missing"),
        count_if(~F.col("has_club")).alias("no_club"),
        count_if(F.col("position_review_needed")).alias("position_review"),
        count_if(F.col("contract_before_snapshot")).alias("past_contract"),
        count_if(F.col("contract_before_snapshot").isNull()).alias("unknown_contract"),
    ).orderBy("cohort").collect()


def describe(eligible):
    # All metrics have small magnitudes here; a common double type permits unpivoting.
    metrics = eligible.select("cohort", F.explode(F.array(*[
        F.struct(F.lit(i).alias("order"), F.lit(name).alias("metric"),
                 F.col(name).cast("double").alias("value"))
        for i, name in enumerate(METRICS)
    ])).alias("m")).select("cohort", "m.*")
    return metrics.groupBy("cohort", "order", "metric").agg(
        F.count("*").alias("n"), F.min("value").alias("minimum"),
        F.percentile("value", [0.25, 0.5, 0.75]).alias("quartiles"),
        F.avg("value").alias("mean"), F.max("value").alias("maximum"),
    ).orderBy("cohort", "order").collect()


def band_counts(eligible, column, definitions):
    band = F.lit(len(definitions) - 1)
    for i in reversed(range(len(definitions) - 1)):
        band = F.when(F.col(column) < definitions[i][0], i).otherwise(band)
    return {(row.cohort, row.band): row["count"] for row in
            eligible.withColumn("band", band).groupBy("cohort", "band").count().collect()}


def report(players, check):
    cohorts = cohort_counts(players)
    require(sum(row.players for row in cohorts) == check.rows, "Cohort totals differ.")
    require(all(row.positive + row.zero + row.missing == row.players for row in cohorts),
            "Value categories do not reconcile.")
    print("1. POOL SIZE AND VALUE COVERAGE (all players)")
    print_table(["Cohort", "Players", "Positive EUR", "Zero EUR", "Missing EUR"],
                [(r.cohort, r.players, r.positive, r.zero, r.missing) for r in cohorts])
    print("2. FLAGS (all players; overlapping counts, no automatic exclusions)")
    print_table(["Cohort", "No club", "Position review", "Past contract", "Unknown contract"],
                [(r.cohort, r.no_club, r.position_review, r.past_contract, r.unknown_contract)
                 for r in cohorts])

    eligible = players.where(F.col("value_eur") > 0)
    print("3. DISTRIBUTIONS (positive-value players only)")
    print("P25/median/P75 are exact percentiles; all money is EUR.\n")
    stats = describe(eligible)
    formatted = []
    for row in stats:
        p25, median, p75 = row.quartiles
        values = [row.minimum, p25, median, row.mean, p75, row.maximum]
        formatted.append([row.cohort, row.metric, row.n] + [f"{v:,.2f}" for v in values])
    print_table(["Cohort", "Metric", "N", "Min", "P25", "Median", "Mean", "P75", "Max"],
                formatted)

    print("4. AGE, RATING AND VALUE BANDS (positive-value players only)")
    for column, definitions in BANDS.items():
        counts = band_counts(eligible, column, definitions)
        rows = []
        for cohort in cohorts:
            total = sum(counts.get((cohort.cohort, i), 0) for i in range(len(definitions)))
            require(total == cohort.positive, f"{column} band counts do not reconcile.")
            for i, (_, label) in enumerate(definitions):
                count = counts.get((cohort.cohort, i), 0)
                share = f"{100 * count / total:.2f}%" if total else "NA"
                rows.append([cohort.cohort, label, count, share])
        print(column)
        print_table(["Cohort", "Band", "Players", "% of positive-value cohort"], rows)

    print("5. LISTED POSITIONS (a multi-position player appears once per listed position)")
    print("Position totals overlap and must not be added as unique-player totals.")
    print("LDM is retained as supplied; the cleaner flags its record for review.\n")
    positions = players.select("cohort", "value_eur", "overall_rating", "age_at_snapshot",
                               F.explode(F.array_distinct("positions_list")).alias("position"))
    positive = F.col("value_eur") > 0
    position_rows = positions.groupBy("cohort", "position").agg(
        F.count("*").alias("players"), count_if(positive).alias("positive"),
        F.percentile(F.when(positive, F.col("age_at_snapshot")), 0.5).alias("median_age"),
        F.percentile(F.when(positive, F.col("overall_rating")), 0.5).alias("median_rating"),
        F.percentile(F.when(positive, F.col("value_eur")), 0.5).alias("median_value"),
    ).orderBy("cohort", F.desc("players"), "position").collect()
    print_table(["Cohort", "Position", "All", "Positive EUR", "Median age*", "Median rating*",
                 "Median EUR*"],
                [[r.cohort, r.position, r.players, r.positive] +
                 [f"{v:,.2f}" if v is not None else "NA"
                  for v in [r.median_age, r.median_rating, r.median_value]] for r in position_rows])
    print("* Position medians use positive-value players only.\n")
    print("INTERPRETATION")
    print("- Age is measured at the source snapshot date, not today.")
    print("- Positive value permits value comparisons; it does not imply transfer availability.")
    print("- FC25 values and ratings are game estimates, not observed fees or match performance.")
    print("- Zero values are retained in the table and are not treated as free transfers.")
    print("- Contract flags describe source records, not verified current contract status.")
    print("- No age, rating, club or contract cutoff has been applied to the positive-value pool.")
    print("- This report describes the pool; it does not yet identify undervalued players.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot-id", type=int, help="Reproduce an existing Iceberg snapshot")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("FootballRecruitmentPool").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    players = None
    try:
        table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            spark._jsparkSession, TABLE)
        table.refresh()
        require(table.currentSnapshot() is not None, "Iceberg table has no committed snapshot.")
        current_id = table.currentSnapshot().snapshotId()
        snapshot_id = args.snapshot_id if args.snapshot_id is not None else current_id
        players = (spark.read.format("iceberg").option("snapshot-id", str(snapshot_id)).load(TABLE)
                   .select(*COLUMNS)
                   .withColumn("cohort", F.when(F.col("is_goalkeeper"), "Goalkeepers")
                               .otherwise("Outfield")).cache())
        check = validate(players)
        print("FOOTBALL RECRUITMENT POOL")
        print(f"Table: {TABLE}")
        print(f"Iceberg snapshot ID: {snapshot_id}")
        print(f"Source snapshot date: {check.date}")
        print(f"Spark version: {spark.version}")
        print(f"Analysis script SHA256: {hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}")
        print(f"Players: {check.rows}; distinct club IDs: {check.clubs}; league IDs: {check.leagues}")
        print("Validation: unique keys, one source date, core fields and nonnegative values passed.\n")
        report(players, check)
        table.refresh()
        if table.currentSnapshot().snapshotId() == current_id:
            print("\nIceberg current snapshot unchanged during analysis.")
        else:
            print("\nIceberg current snapshot changed elsewhere; this report used the pinned snapshot.")
        print("PASS: recruitment-pool summary complete; cohort and band counts reconcile.")
    finally:
        if players is not None:
            players.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
