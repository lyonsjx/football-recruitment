"""Audit proposed striker similarity features from a pinned Iceberg snapshot.

Read-only: prints aggregate statistics and Pearson correlations to stdout.
Run through infra/stack.sh; redirect stdout to reports/striker_feature_audit.txt.
No imputation, feature removal, scaling or player ranking is performed here.
"""

import argparse
import hashlib
import math
from functools import reduce
from itertools import combinations
from operator import and_, or_
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import NumericType


TABLE = "football.recruitment.players"
FEATURES = [
    "finishing", "positioning", "shot_power", "acceleration", "sprint_speed",
    "ball_control", "dribbling", "short_passing", "heading_accuracy", "jumping",
    "strength", "stamina",
]
CORE = ["player_id", "snapshot_date", "positions_list", "is_goalkeeper",
        "value_eur", "position_review_needed"]
# A review threshold chosen for this exploratory audit, not a significance test.
CORRELATION_REVIEW_THRESHOLD = 0.85


def require(condition, message):
    if not condition:
        raise ValueError(message)


def count_if(condition):
    return F.count(F.when(condition, 1))


def table_print(headers, rows):
    rows = [[str(v) if v is not None else "NA" for v in row] for row in rows]
    widths = [max([len(h)] + [len(row[i]) for row in rows]) for i, h in enumerate(headers)]
    for row in [headers, ["-" * width for width in widths]] + rows:
        print("  ".join(value.ljust(width) for value, width in zip(row, widths)).rstrip())
    print()


def number(value):
    return f"{value:.4f}" if value is not None and math.isfinite(value) else "NA"


def valid_rating(column):
    return (column.isNotNull() & ~F.isnan(column) & column.between(0, 99)
            & (column == F.floor(column)))


def audit_features(pool):
    # Display per-feature coverage; correlations below use the same complete rows
    # for all pairs, rather than silently switching samples from pair to pair.
    long = pool.select(F.explode(F.array(*[
        F.struct(F.lit(i).alias("order"), F.lit(name).alias("feature"),
                 F.col(name).cast("double").alias("value"))
        for i, name in enumerate(FEATURES)
    ])).alias("m")).select("m.*")
    valid = valid_rating(F.col("value"))
    long = long.withColumn("valid_value", F.when(valid, F.col("value")))
    summaries = long.groupBy("order", "feature").agg(
        count_if(F.col("value").isNull()).alias("missing"),
        count_if(F.col("value").isNotNull() & ~valid).alias("invalid"),
        F.count("valid_value").alias("valid"),
        F.countDistinct("valid_value").alias("distinct"),
        F.min("valid_value").alias("minimum"),
        F.percentile("valid_value", [0.25, 0.5, 0.75]).alias("quartiles"),
        F.avg("valid_value").alias("mean"),
        F.stddev_samp("valid_value").alias("sd"),
        F.max("valid_value").alias("maximum"),
    ).orderBy("order").collect()

    print("FEATURE COVERAGE AND VARIATION")
    print("Valid ratings are whole numbers from 0 to 99. Statistics use valid values.")
    print("SD is sample standard deviation; quartiles are exact percentiles.\n")
    display = []
    for row in summaries:
        quartiles = row.quartiles if row.quartiles is not None else [None, None, None]
        values = [row.minimum, *quartiles, row.maximum, row.mean, row.sd]
        display.append([row.feature, row.valid, row.missing, row.invalid, row.distinct]
                       + [number(value) for value in values])
    table_print(["Feature", "Valid", "Missing", "Invalid", "Distinct", "Min", "P25",
                 "Median", "P75", "Max", "Mean", "SD"], display)

    complete = pool.where(reduce(and_, [valid_rating(F.col(f).cast("double")) for f in FEATURES]))
    complete_count = complete.count()
    print(f"Complete, valid feature rows: {complete_count}")
    print(f"Rows excluded from correlation calculations: {pool.count() - complete_count}")
    require(complete_count >= 2, "At least two complete rows are needed for correlations.")
    pairs = list(combinations(FEATURES, 2))
    correlations = complete.agg(*[
        F.corr(left, right).alias(f"pair_{i}") for i, (left, right) in enumerate(pairs)
    ]).first()
    results = [(left, right, correlations[f"pair_{i}"]) for i, (left, right) in enumerate(pairs)]
    results.sort(key=lambda r: (-abs(r[2]) if r[2] is not None and math.isfinite(r[2])
                               else math.inf, r[0], r[1]))
    flagged = [(left, right, r) for left, right, r in results
               if r is not None and math.isfinite(r) and abs(r) >= CORRELATION_REVIEW_THRESHOLD]
    undefined = sum(r is None or not math.isfinite(r) for _, _, r in results)
    print(f"\nPEARSON CORRELATIONS: all {len(pairs)} pairs, ordered by absolute correlation")
    print(f"Review flag: abs(r) >= {CORRELATION_REVIEW_THRESHOLD}; a heuristic, not a removal rule.")
    print("All pairs use the same complete, valid striker sample.\n")
    table_print(["Feature A", "Feature B", "Pearson r", "Review"],
                [(left, right, number(r),
                  "yes" if r is not None and math.isfinite(r)
                  and abs(r) >= CORRELATION_REVIEW_THRESHOLD else "")
                 for left, right, r in results])
    missing = sum(row.missing for row in summaries)
    invalid = sum(row.invalid for row in summaries)
    constant = [row.feature for row in summaries if row.distinct <= 1]
    print("AUDIT SUMMARY")
    print(f"Proposed attributes: {len(FEATURES)}")
    print(f"Missing feature cells: {missing}")
    print(f"Invalid feature cells: {invalid}")
    print(f"Constant or empty attributes: {len(constant)}")
    print(f"Undefined correlations: {undefined}")
    print(f"Pairs flagged for review: {len(flagged)}")
    if constant:
        print("Constant or empty: " + ", ".join(constant))
    print("\nINTERPRETATION")
    print("- Correlation flags identify possible overlap, not interchangeable football skills.")
    print("- Shared overall ability can also cause attributes to move together.")
    print("- Standardising a feature changes its scale; it does not remove correlation.")
    print("- Feature and domain weights still need an explicit choice before similarity scoring.")
    print("- Age, value, overall rating and potential are not similarity features in this audit.")
    print("- Multi-position players with ST are included once; goalkeepers are excluded.")
    print("- Position-review flags are retained; no labels have been remapped.")
    print("- This is a descriptive audit of FC25 attributes, not a validated recruitment model.")
    require(missing == 0 and invalid == 0 and not constant and undefined == 0,
            "Review feature-quality issues before calculating similarity; no data was changed.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot-id", type=int, help="Reproduce an existing Iceberg snapshot")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("FootballStrikerFeatureAudit").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    players = pool = None
    try:
        table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            spark._jsparkSession, TABLE)
        table.refresh()
        require(table.currentSnapshot() is not None, "Iceberg table has no committed snapshot.")
        current_id = table.currentSnapshot().snapshotId()
        snapshot_id = args.snapshot_id if args.snapshot_id is not None else current_id
        players = (spark.read.format("iceberg").option("snapshot-id", str(snapshot_id))
                   .load(TABLE).select(*(CORE + FEATURES)).cache())
        require(all(isinstance(players.schema[f].dataType, NumericType) for f in FEATURES),
                "Proposed feature columns must be numeric.")
        core_null = reduce(or_, [F.col(c).isNull() for c in CORE if c != "value_eur"])
        invalid_core = (core_null | (F.trim("player_id") == "")
                        | (F.size("positions_list") == 0)
                        | F.exists("positions_list", lambda p: p.isNull() | (F.trim(p) == ""))
                        | ~F.col("is_goalkeeper").eqNullSafe(F.array_contains("positions_list", "GK")))
        check = players.agg(
            F.count("*").alias("rows"), F.countDistinct("player_id", "snapshot_date").alias("keys"),
            F.countDistinct("snapshot_date").alias("dates"), F.min("snapshot_date").alias("date"),
            count_if(invalid_core).alias("bad_core"),
            count_if(F.col("value_eur") < 0).alias("negative_value"),
        ).first()
        require(check.rows > 0 and check.dates == 1, "A nonempty table with one source date is required.")
        require(check.rows == check.keys and check.bad_core == 0 and check.negative_value == 0,
                "Player identity, position or value checks failed.")
        strikers = players.where(F.array_contains("positions_list", "ST") & ~F.col("is_goalkeeper"))
        pool = strikers.where(F.col("value_eur") > 0).cache()
        count = pool.count()
        require(count >= 2, "At least two positive-value strikers are required.")
        coverage = strikers.agg(
            F.count("*").alias("rows"), count_if(F.col("value_eur") == 0).alias("zero"),
            count_if(F.col("value_eur").isNull()).alias("missing"),
        ).first()
        require(count + coverage.zero + coverage.missing == coverage.rows,
                "Striker value coverage does not reconcile.")
        print("STRIKER FEATURE AUDIT")
        print(f"Table: {TABLE}")
        print(f"Iceberg snapshot ID: {snapshot_id}")
        print(f"Source snapshot date: {check.date}")
        print(f"Spark version: {spark.version}")
        print(f"Analysis script SHA256: {hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}")
        print(f"All ST outfield players: {coverage.rows}")
        print(f"Excluded zero values: {coverage.zero}; excluded missing values: {coverage.missing}")
        print(f"Positive-value ST players audited: {count}")
        print(f"Position-review records retained: {pool.where('position_review_needed').count()}")
        print("Validation: unique keys, one source date, core fields and value coverage passed.\n")
        audit_features(pool)
        table.refresh()
        if table.currentSnapshot().snapshotId() == current_id:
            print("\nIceberg current snapshot unchanged during analysis.")
        else:
            print("\nIceberg current snapshot changed elsewhere; this report used the pinned snapshot.")
        print("PASS: striker feature audit complete; quality checks passed; correlation review reported.")
    finally:
        if pool is not None:
            pool.unpersist()
        if players is not None:
            players.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
