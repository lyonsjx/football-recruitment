"""Rank lower-valued strikers using two explicit similarity-weighting schemes.

Read-only Spark/Iceberg analysis. Requires sibling striker_feature_audit.py.
Save stdout under ignored data/processed: this report contains player records.
Example: spark-submit striker_shortlist.py --player-id 239085 --top-k 10
"""

import argparse
import hashlib
import math
from functools import reduce
from operator import and_, or_
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import NumericType

import striker_feature_audit as audit


TABLE = audit.TABLE
FEATURES = audit.FEATURES
DOMAINS = {
    "Goal threat": ["finishing", "positioning", "shot_power"],
    "Pace": ["acceleration", "sprint_speed"],
    "Ball use": ["ball_control", "dribbling", "short_passing"],
    "Aerial/physical": ["heading_accuracy", "jumping", "strength"],
    "Stamina": ["stamina"],
}
META = ["player_id", "snapshot_date", "name", "positions_list", "is_goalkeeper",
        "value_eur", "age_at_snapshot", "overall_rating", "potential",
        "position_review_needed", "contract_before_snapshot", "club_id", "club_name"]
require, count_if, table_print = audit.require, audit.count_if, audit.table_print


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def weights():
    flattened = [feature for domain in DOMAINS.values() for feature in domain]
    require(len(flattened) == len(set(flattened)) and set(flattened) == set(FEATURES),
            "The audited features and domain definitions must agree.")
    area = {feature: 1 / (len(DOMAINS) * len(features))
            for features in DOMAINS.values() for feature in features}
    equal = {feature: 1 / len(FEATURES) for feature in FEATURES}
    require(math.isclose(sum(area.values()), 1) and math.isclose(sum(equal.values()), 1),
            "Each weighting scheme must sum to one.")
    return area, equal


def validate_source(players):
    required = ["player_id", "snapshot_date", "positions_list", "is_goalkeeper"]
    bad = (reduce(or_, [F.col(c).isNull() for c in required])
           | (F.trim("player_id") == "") | (F.size("positions_list") == 0)
           | F.exists("positions_list", lambda p: p.isNull() | (F.trim(p) == ""))
           | ~F.col("is_goalkeeper").eqNullSafe(F.array_contains("positions_list", "GK")))
    check = players.agg(
        F.count("*").alias("rows"), F.countDistinct("player_id", "snapshot_date").alias("keys"),
        F.countDistinct("snapshot_date").alias("dates"), F.min("snapshot_date").alias("date"),
        count_if(bad).alias("bad_core"), count_if(F.col("value_eur") < 0).alias("negative_value"),
    ).first()
    require(check.rows > 0 and check.dates == 1, "A nonempty table with one source date is required.")
    require(check.rows == check.keys and check.bad_core == 0 and check.negative_value == 0,
            "Identity, position or value validation failed.")
    return check


def fit_scale(pool):
    require(all(isinstance(pool.schema[f].dataType, NumericType) for f in FEATURES),
            "Similarity features must be numeric.")
    valid = reduce(and_, [audit.valid_rating(F.col(f).cast("double")) for f in FEATURES])
    require(pool.where(~valid).limit(1).count() == 0,
            "Missing or invalid similarity features; rerun the feature audit.")
    metadata_ok = reduce(and_, [F.col(f).isNotNull() for f in
                               ["name", "age_at_snapshot", "overall_rating", "potential",
                                "position_review_needed"]])
    require(pool.where(~metadata_ok).limit(1).count() == 0, "Missing shortlist display fields.")
    expressions = []
    for feature in FEATURES:
        expressions.extend([F.avg(feature).alias(feature + "_mean"),
                            F.stddev_samp(feature).alias(feature + "_sd")])
    row = pool.agg(*expressions).first()
    scale = {f: (row[f + "_mean"], row[f + "_sd"]) for f in FEATURES}
    require(all(mean is not None and sd is not None and math.isfinite(mean)
                and math.isfinite(sd) and sd > 0 for mean, sd in scale.values()),
            "Features need finite means and positive standard deviations.")
    return scale


def score_players(pool, target, scale, area_weights, equal_weights):
    # Standardise within the full positive-value ST pool, including the target.
    # The same fitted parameters are used for both weighting schemes.
    squared_differences = {}
    for feature in FEATURES:
        mean, sd = scale[feature]
        z_player = (F.col(feature).cast("double") - F.lit(mean)) / F.lit(sd)
        z_target = (float(target[feature]) - mean) / sd
        squared_differences[feature] = F.pow(z_player - F.lit(z_target), 2)
    return pool.withColumns({
        "area_distance": F.sqrt(sum(area_weights[f] * squared_differences[f] for f in FEATURES)),
        "equal_distance": F.sqrt(sum(equal_weights[f] * squared_differences[f] for f in FEATURES)),
    })


def show_shortlist(title, rows, distance, target):
    print(title)
    print("Values and differences are in EUR millions; lower distance means a closer feature profile.\n")
    display = []
    for rank, row in enumerate(rows, 1):
        gap = target.value_eur - row.value_eur
        percent = 100 * gap / target.value_eur
        display.append([rank, row.player_id, row.name, row.age_at_snapshot, row.overall_rating,
                        row.potential, f"{row.value_eur / 1_000_000:.3f}",
                        f"{gap / 1_000_000:.3f}", f"{percent:.2f}", f"{row[distance]:.4f}"])
    table_print(["Rank", "ID", "Name", "Age", "OVR", "POT", "Value EURm",
                 "Lower EURm", "Lower %", "Distance"], display)


def report(target, pool_count, candidate_count, scale, area_weights, equal_weights, area_top, equal_top):
    print(f"Target: {target.name} (player_id={target.player_id})")
    print(f"Listed positions: {', '.join(target.positions_list)}")
    print(f"Age at source snapshot: {target.age_at_snapshot}; overall: {target.overall_rating}; "
          f"potential: {target.potential}")
    print(f"Recorded value EUR: {target.value_eur:,.2f}")
    print(f"Scaling pool: {pool_count} unique positive-value ST outfield players, including target")
    print(f"Eligible candidates with a strictly lower recorded value: {candidate_count}")
    print("No age, overall-rating, club or contract cutoff applied.\n")
    print("METHOD")
    print("z = (attribute - pool mean) / pool sample SD")
    print("distance = sqrt(sum(attribute weight * (candidate z - target z)^2))")
    print("Area model: each of five areas gets 20%, divided equally among its attributes.")
    print("Equal model: each of 12 attributes gets 1/12 of the total weight.")
    print("Neither scheme is fitted to recruitment outcomes; these are explicit baseline choices.")
    print("Scores are distances, not percentages or probabilities.\n")
    table_print(["Area", "Feature", "Mean", "Sample SD", "Area-model weight", "Equal-model weight"],
                [[domain, f, f"{scale[f][0]:.6f}", f"{scale[f][1]:.6f}",
                  f"{area_weights[f]:.8f}", f"{equal_weights[f]:.8f}"]
                 for domain, features in DOMAINS.items() for f in features])
    show_shortlist("AREA-WEIGHTED SHORTLIST", area_top, "area_distance", target)
    show_shortlist("EQUAL-ATTRIBUTE SHORTLIST", equal_top, "equal_distance", target)
    area_ids, equal_ids = {r.player_id for r in area_top}, {r.player_id for r in equal_top}
    common = area_ids & equal_ids
    union = area_ids | equal_ids
    print("WEIGHTING SENSITIVITY")
    print(f"Top-{len(area_top)} overlap: {len(common)}/{len(area_top)}")
    print(f"Top-list Jaccard similarity: {len(common) / len(union):.4f}")
    print("Area-only: " + (", ".join(f"{r.name} ({r.player_id})" for r in area_top
                                          if r.player_id not in equal_ids) or "none"))
    print("Equal-only: " + (", ".join(f"{r.name} ({r.player_id})" for r in equal_top
                                           if r.player_id not in area_ids) or "none"))
    print("Overlap measures sensitivity for this target only; it does not validate either model.\n")

    print("LARGEST ATTRIBUTE DIFFERENCES FOR THE FIRST THREE AREA-WEIGHTED CANDIDATES")
    print("Delta SD = (candidate - target) / pool SD; negative means below the target rating.\n")
    differences = []
    for row in area_top[:3]:
        gaps = [(f, (row[f] - target[f]) / scale[f][1]) for f in FEATURES]
        for feature, gap in sorted(gaps, key=lambda item: (-abs(item[1]), item[0]))[:3]:
            differences.append([row.name, feature, target[feature], row[feature], f"{gap:+.4f}"])
    table_print(["Candidate", "Attribute", "Target rating", "Candidate rating", "Delta SD"], differences)

    print("CONTEXT FLAGS FOR THE TARGET AND THE UNION OF BOTH SHORTLISTS")
    print("Contract flags describe the source snapshot; a missing club is not proof of free agency.\n")
    shown = {target.player_id: target}
    shown.update({row.player_id: row for row in area_top + equal_top})
    table_print(["ID", "Name", "Club", "Position review", "Contract before snapshot"],
                [[r.player_id, r.name, r.club_name or "unknown", r.position_review_needed,
                  r.contract_before_snapshot] for r in shown.values()])
    print("LIMITATIONS")
    print("- Values are FC25 estimates at the source snapshot, not observed transfer fees.")
    print("- A lower recorded value does not establish availability, affordability or undervaluation.")
    print("- Wages, transfer willingness and current contracts are not modelled.")
    print("- Age, overall rating and potential are displayed, but are not similarity features.")
    print("- Quality and playing style can both affect these attribute distances.")
    print("- Correlations remain; standardisation and domain weights do not decorrelate features.")
    print("- No graph analysis or clustering is performed in this baseline.")
    print("- Keep this player-level report outside Git until redistribution rights are confirmed.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--player-id", required=True, help="Stable player ID from the cleaned table")
    parser.add_argument("--top-k", type=int, default=10)
    parser.add_argument("--snapshot-id", type=int, help="Reproduce an existing Iceberg snapshot")
    args = parser.parse_args()
    require(1 <= args.top_k <= 50, "--top-k must be between 1 and 50.")
    area_weights, equal_weights = weights()
    spark = SparkSession.builder.appName("FootballStrikerShortlist").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    players = pool = scored = None
    try:
        table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            spark._jsparkSession, TABLE)
        table.refresh()
        require(table.currentSnapshot() is not None, "Iceberg table has no committed snapshot.")
        current_id = table.currentSnapshot().snapshotId()
        snapshot_id = args.snapshot_id if args.snapshot_id is not None else current_id
        players = (spark.read.format("iceberg").option("snapshot-id", str(snapshot_id))
                   .load(TABLE).select(*(META + FEATURES)).cache())
        check = validate_source(players)
        pool = players.where(F.array_contains("positions_list", "ST") & ~F.col("is_goalkeeper")
                             & (F.col("value_eur") > 0)).cache()
        pool_count = pool.count()
        require(pool_count >= 2, "At least two positive-value strikers are required.")
        targets = pool.where(F.col("player_id") == args.player_id).collect()
        require(len(targets) == 1, "Target ID must identify one positive-value ST outfield player.")
        target = targets[0]
        scale = fit_scale(pool)
        scored = score_players(pool, target, scale, area_weights, equal_weights).cache()
        bad_distance = reduce(or_, [F.col(c).isNull() | F.isnan(c) | (F.col(c) < 0)
                                   | (F.col(c) == float("inf"))
                                   for c in ["area_distance", "equal_distance"]])
        require(scored.where(bad_distance).limit(1).count() == 0, "Nonfinite or negative distances.")
        self_row = scored.where(F.col("player_id") == args.player_id).first()
        require(abs(self_row.area_distance) < 1e-12 and abs(self_row.equal_distance) < 1e-12,
                "Target self-distance must be zero under both schemes.")
        candidates = scored.where((F.col("player_id") != args.player_id)
                                  & (F.col("value_eur") < F.lit(target.value_eur)))
        candidate_count = candidates.count()
        require(candidate_count > 0, "No strictly lower-valued candidates exist for this target.")
        k = min(args.top_k, candidate_count)
        area_top = candidates.orderBy("area_distance", "player_id").limit(k).collect()
        equal_top = candidates.orderBy("equal_distance", "player_id").limit(k).collect()
        for rows, distance in [(area_top, "area_distance"), (equal_top, "equal_distance")]:
            require(len(rows) == k and len({r.player_id for r in rows}) == k, "Shortlist keys differ.")
            require(all(r.player_id != args.player_id and 0 < r.value_eur < target.value_eur
                        for r in rows), "Candidate value eligibility failed.")
            ordering = [(r[distance], r.player_id) for r in rows]
            require(ordering == sorted(ordering), "Candidate rank order failed.")
        print("STRIKER SIMILARITY SHORTLIST")
        print(f"Table: {TABLE}")
        print(f"Iceberg snapshot ID: {snapshot_id}")
        print(f"Source snapshot date: {check.date}")
        print(f"Spark version: {spark.version}")
        print(f"Analysis script SHA256: {digest(__file__)}")
        print(f"Feature audit helper SHA256: {digest(audit.__file__)}")
        print(f"Requested top-k: {args.top_k}; returned per model: {k}")
        print("Tie-break: ascending player_id for equal distances.\n")
        report(target, pool_count, candidate_count, scale, area_weights, equal_weights, area_top, equal_top)
        table.refresh()
        if table.currentSnapshot().snapshotId() == current_id:
            print("\nIceberg current snapshot unchanged during analysis.")
        else:
            print("\nIceberg current snapshot changed elsewhere; this report used the pinned snapshot.")
        print("PASS: shortlist complete; features, distances, eligibility and rank checks passed.")
    finally:
        for frame in [scored, pool, players]:
            if frame is not None:
                frame.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
