"""Validate player data and optionally publish a checked local Parquet release.

All 74 source column names are retained. Numeric fields are typed in place,
identifiers remain strings, and source financial/date/list text is preserved.
Run without --write to inspect; --write publishes under data/processed/.
"""

import argparse
import hashlib
import json
import os
import platform
import re
import shutil
import tempfile
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

EXPECTED_SOURCE_SHA256 = "576bf5dd7a178ae285f2ee6167a1fe2cebf58a36312e07c08d6cd63a812874b7"
RATING_COLUMNS = """
crossing finishing heading_accuracy short_passing volleys dribbling curve
fk_accuracy long_passing ball_control acceleration sprint_speed agility
reactions balance shot_power jumping stamina strength long_shots aggression
interceptions positioning vision penalties composure defensive_awareness
standing_tackle sliding_tackle gk_diving gk_handling gk_kicking gk_positioning
gk_reflexes
""".split()
CORE_INTEGER_COLUMNS = [
    "height_cm", "weight_kg", "overall_rating", "potential", "weak_foot",
    "skill_moves", "international_reputation",
] + RATING_COLUMNS
INTEGER_COLUMNS = CORE_INTEGER_COLUMNS + ["club_kit_number", "country_kit_number"]
ID_COLUMNS = ["club_id", "club_league_id", "country_id", "country_league_id"]
POSITION_CODES = "GK CB LB RB LWB RWB CDM CM CAM LM RM LW RW CF ST".split()


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def count_conditions(frame, conditions):
    return frame.agg(*[
        F.coalesce(F.sum(F.when(condition, 1).otherwise(0)), F.lit(0)).alias(label)
        for label, condition in conditions.items()
    ]).first().asDict()


def integer_value(name):
    text = F.trim(F.col(name))
    # Accept integral decimal text such as 16.0; reject 16.5 rather than round it.
    return F.when(text.rlike(r"^[0-9]+(?:\.0+)?$"), text.cast("int"))


def identifier_value(name):
    text = F.trim(F.col(name))
    return F.when(
        text.rlike(r"^[0-9]+(?:\.0+)?$"), F.regexp_replace(text, r"\.0+$", "")
    )


def normalize_fields(players):
    conversions = {name: integer_value(name) for name in INTEGER_COLUMNS}
    conversions.update({name: identifier_value(name) for name in ID_COLUMNS})
    checks = count_conditions(players, {
        name: is_present(name) & expression.isNull()
        for name, expression in conversions.items()
    })
    failures = {name: count for name, count in checks.items() if count}
    if failures:
        raise ValueError(f"Invalid numeric/identifier source values: {failures}")

    # Non-numeric source text is retained; blank cells become null.
    players = players.select(*[
        conversions[name].alias(name) if name in conversions else
        F.when(is_present(name), F.col(name)).alias(name)
        for name in players.columns
    ])
    for source, destination in {
        "positions": "positions_list",
        "specialities": "specialities_list",
        "play_styles": "play_styles_list",
    }.items():
        players = players.withColumn(
            destination,
            F.when(is_present(source), F.split(F.trim(F.col(source)), r"\s*,\s*")),
        )
    players = (
        players.withColumn("is_goalkeeper", F.array_contains("positions_list", "GK"))
        .withColumn("has_club", F.col("club_id").isNotNull())
        .withColumn("potential_gap", F.col("potential") - F.col("overall_rating"))
        .withColumn(
            "has_real_face",
            F.when(F.col("real_face") == "Yes", True)
            .when(F.col("real_face") == "No", False),
        )
        .withColumn(
            "position_review_needed",
            F.when(F.col("positions_list").isNotNull(),
                   F.size(F.array_except(
                       F.col("positions_list"), F.array(*[F.lit(p) for p in POSITION_CODES])
                   )) > 0),
        )
    )
    return players, {
        "Failed integer conversions": sum(checks[name] for name in INTEGER_COLUMNS),
        "Failed identifier conversions": sum(checks[name] for name in ID_COLUMNS),
    }


def is_present(name):
    """Treat null, empty and space-only source cells as absent."""
    return F.col(name).isNotNull() & (F.trim(F.col(name)) != "")


def euro_amount(name):
    """Expand source euro amounts such as €115.5M into decimal euros."""
    text = F.trim(F.col(name))
    pattern = r"^€([0-9]+(?:\.[0-9]+)?)([KMB]?)$"
    amount = F.regexp_extract(text, pattern, 1).cast("decimal(18,6)")
    suffix = F.regexp_extract(text, pattern, 2)
    multiplier = (
        F.when(suffix == "K", 1_000)
        .when(suffix == "M", 1_000_000)
        .when(suffix == "B", 1_000_000_000)
        .otherwise(1)
    )
    return F.when(text.rlike(pattern), amount * multiplier).cast("decimal(18,2)")


def parsed_date(name, pattern):
    """Return a date, or null for absent/invalid input; validation follows."""
    return F.to_date(F.try_to_timestamp(F.trim(F.col(name)), F.lit(pattern)))


def add_typed_fields(players):
    """Add financial/date fields without replacing the original text."""
    for source, destination in {
        "value": "value_eur",
        "wage": "wage_eur",
        "release_clause": "release_clause_eur",
    }.items():
        players = players.withColumn(destination, euro_amount(source))

    for source, destination in {
        "version": "snapshot_date",
        "dob": "birth_date",
        "club_joined": "club_joined_date",
    }.items():
        players = players.withColumn(destination, parsed_date(source, "yyyy-MM-dd"))

    contract = F.trim(F.col("club_contract_valid_until"))
    year_only = contract.rlike(r"^[0-9]{4}$")
    players = players.withColumn(
        "contract_end_date", parsed_date("club_contract_valid_until", "MMM d, yyyy")
    )
    players = players.withColumn(
        "contract_end_year",
        F.when(year_only, contract.cast("int"))
        .otherwise(F.year("contract_end_date")),
    ).withColumn(
        "contract_precision",
        F.when(year_only, F.lit("year"))
        .when(F.col("contract_end_date").isNotNull(), F.lit("day")),
    )

    birthday_not_reached = (
        F.date_format("snapshot_date", "MMdd")
        < F.date_format("birth_date", "MMdd")
    ).cast("int")
    return (
        players.withColumn(
            "age_at_snapshot",
            F.year("snapshot_date") - F.year("birth_date") - birthday_not_reached,
        )
        .withColumn("value_is_zero", F.col("value_eur") == 0)
        .withColumn("wage_is_zero", F.col("wage_eur") == 0)
        .withColumn(
            "has_positive_value", F.coalesce(F.col("value_eur") > 0, F.lit(False))
        )
        .withColumn(
            "contract_before_snapshot",
            F.when(
                F.col("contract_precision") == "day",
                F.col("contract_end_date") < F.col("snapshot_date"),
            ).when(
                F.col("contract_precision") == "year",
                F.col("contract_end_year") < F.year("snapshot_date"),
            ),
        )
    )


def parquet_checksums(release):
    return [
        {"path": str(path.relative_to(release)), "bytes": path.stat().st_size,
         "sha256": sha256_file(path)}
        for path in sorted((release / "players.parquet").glob("*.parquet"))
    ]


def verify_saved_table(spark, expected, path, expected_count):
    actual = spark.read.parquet(str(path))
    expected_types = [(f.name, f.dataType.simpleString()) for f in expected.schema]
    actual_types = [(f.name, f.dataType.simpleString()) for f in actual.schema]
    if expected_types != actual_types:
        raise ValueError("Saved Parquet schema differs from the cleaned schema.")
    actual = actual.select(expected.columns)
    if actual.count() != expected_count:
        raise ValueError("Saved Parquet row count does not match.")
    # Compare full records, including nulls, decimals and arrays, in both directions.
    if (expected.exceptAll(actual).limit(1).count()
            or actual.exceptAll(expected).limit(1).count()):
        raise ValueError("Saved Parquet records differ from the cleaned records.")


def publish_release(spark, players, project_root, release_name, manifest):
    processed = project_root / "data/processed"
    processed.mkdir(parents=True, exist_ok=True)
    final = processed / release_name
    if final.exists():
        saved = json.loads((final / "manifest.json").read_text(encoding="utf-8"))
        for key in ["source_sha256", "cleaning_script_sha256"]:
            if saved.get(key) != manifest[key]:
                raise ValueError(
                    f"Existing release differs in {key}. Use a new --release name."
                )
        if parquet_checksums(final) != saved.get("parquet_files"):
            raise ValueError("Existing Parquet files do not match their checksums.")
        verify_saved_table(spark, players, final / "players.parquet", manifest["output_rows"])
        print("Existing release verified and reused; no rows appended.")
        return final

    staging = Path(tempfile.mkdtemp(prefix=f".{release_name}-", dir=processed))
    try:
        (
            players.coalesce(1).sortWithinPartitions("player_id", "snapshot_date")
            .write.mode("errorifexists").parquet(str(staging / "players.parquet"))
        )
        verify_saved_table(spark, players, staging / "players.parquet", manifest["output_rows"])
        (staging / "schema.json").write_text(
            json.dumps(players.schema.jsonValue(), indent=2) + "\n", encoding="utf-8"
        )
        manifest["parquet_files"] = parquet_checksums(staging)
        if not manifest["parquet_files"]:
            raise ValueError("No Parquet data files were produced.")
        (staging / "manifest.json").write_text(
            json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
        )
        if final.exists():
            raise FileExistsError(f"Another run created {final}; existing data retained.")
        staging.rename(final)
    finally:
        # This directory was created by this invocation and is never an older release.
        if staging.exists():
            shutil.rmtree(staging)
    print("Parquet read-back passed: schema, count and all records match.")
    return final


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true", help="Publish a local Parquet release")
    parser.add_argument("--release", default="players_v1", help="Folder name under data/processed")
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", args.release):
        parser.error("--release must contain only letters, digits, underscores or hyphens")
    project_root = Path(__file__).resolve().parents[1]
    csv_path = project_root / "data/raw/new-players-data-full.csv"
    source_hash = sha256_file(csv_path)
    if source_hash != EXPECTED_SOURCE_SHA256:
        raise ValueError("Source checksum differs from the reviewed snapshot; profile it first.")
    spark = (
        SparkSession.builder.appName("FootballRecruitmentCleaning")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        raw = (
            spark.read.option("header", True)
            .option("inferSchema", False)
            .option("multiLine", True)
            .option("escape", '"')
            .csv(str(csv_path))
            .cache()
        )
        raw_count = raw.count()
        if raw_count == 0:
            raise ValueError("The source contains no data rows.")

        pattern = r"^https://cdn\.sofifa\.net/players/(\d{3})/(\d{3})/[^/]+$"
        player_id = F.when(
            F.col("image").rlike(pattern),
            F.concat(
                F.regexp_extract("image", pattern, 1),
                F.regexp_extract("image", pattern, 2),
            ),
        )
        distinct = raw.dropDuplicates().withColumn("player_id", player_id)
        normalized, conversion_counts = normalize_fields(distinct)
        players = add_typed_fields(normalized).cache()
        player_count = players.count()
        raw.unpersist()

        problems = {
            "Missing player IDs": F.col("player_id").isNull(),
            "Missing/invalid snapshot dates": F.col("snapshot_date").isNull(),
            "Missing/invalid birth dates": F.col("birth_date").isNull(),
            "Birth dates after snapshot": F.col("birth_date") > F.col("snapshot_date"),
            "Missing positions": F.col("positions_list").isNull(),
            "Empty position tokens": F.array_contains("positions_list", ""),
            "Unknown real_face values": is_present("real_face") & F.col("has_real_face").isNull(),
            "Potential below overall": F.col("potential_gap") < 0,
            "Nonpositive height or weight": (F.col("height_cm") <= 0) | (F.col("weight_kg") <= 0),
        }
        for name in CORE_INTEGER_COLUMNS:
            problems[f"Missing core field: {name}"] = F.col(name).isNull()
        for name in RATING_COLUMNS + ["overall_rating", "potential"]:
            problems[f"Rating outside 0-99: {name}"] = ~F.col(name).between(0, 99)
        for name in ["weak_foot", "skill_moves", "international_reputation"]:
            problems[f"Score outside 1-5: {name}"] = ~F.col(name).between(1, 5)
        for source, destination in {
            "value": "value_eur",
            "wage": "wage_eur",
            "release_clause": "release_clause_eur",
            "club_joined": "club_joined_date",
            "club_contract_valid_until": "contract_end_year",
        }.items():
            problems[f"Failed conversions: {source}"] = (
                is_present(source) & F.col(destination).isNull()
            )

        counts = count_conditions(players, problems)
        counts.update(conversion_counts)
        counts["Duplicate player/snapshot keys"] = (
            players.groupBy("player_id", "snapshot_date")
            .count().filter(F.col("count") > 1).count()
        )

        print(f"\nInput rows: {raw_count}")
        print(f"Exact duplicate copies removed: {raw_count - player_count}")
        print(f"Rows after exact deduplication: {player_count}")
        print(f"Cleaned columns: {len(players.columns)}")
        print("\nValidation:")
        for label, count in counts.items():
            if count:
                print(f"{label}: {count}")
        if any(counts.values()):
            raise ValueError("Validation failed; review source values before continuing.")
        print("Failed validation checks: 0")
        print("Failed integer conversions: 0")
        print("Failed identifier conversions: 0")
        print("Duplicate player/snapshot keys: 0")

        summary = players.agg(
            F.min("age_at_snapshot").alias("age_min"),
            F.max("age_at_snapshot").alias("age_max"),
            F.sum(F.col("value_is_zero").cast("int")).alias("zero_values"),
            F.sum(F.col("wage_is_zero").cast("int")).alias("zero_wages"),
            F.sum(F.col("contract_before_snapshot").cast("int")).alias("past_contracts"),
            F.sum(F.col("position_review_needed").cast("int")).alias("position_reviews"),
            F.sum(F.col("is_goalkeeper").cast("int")).alias("goalkeepers"),
        ).first()
        print(f"\nAge range at snapshot: {summary.age_min}-{summary.age_max}")
        print(f"Zero player values retained and flagged: {summary.zero_values}")
        print(f"Zero wages retained and flagged: {summary.zero_wages}")
        print(f"Contract values before snapshot flagged: {summary.past_contracts}")
        print(f"Position labels requiring review: {summary.position_reviews}")
        print(f"Goalkeepers: {summary.goalkeepers}")
        if not args.write:
            print("Validation passed. Run with --write to create the local Parquet release.")
            return

        manifest = {
            "release": args.release,
            "created_at_utc": datetime.now(timezone.utc).isoformat(),
            "source_file": csv_path.name,
            "source_sha256": source_hash,
            "source_bytes": csv_path.stat().st_size,
            "input_rows": raw_count,
            "exact_duplicate_copies_removed": raw_count - player_count,
            "output_rows": player_count,
            "output_columns": len(players.columns),
            "snapshot_dates": sorted(str(r.snapshot_date) for r in players.select("snapshot_date").distinct().collect()),
            "primary_key": ["player_id", "snapshot_date"],
            "cleaning_script_sha256": sha256_file(__file__),
            "git_commit": os.environ.get("FOOTBALL_CODE_COMMIT"),
            "git_worktree_dirty": os.environ.get("FOOTBALL_CODE_DIRTY", "unknown"),
            "image_reference": os.environ.get("FOOTBALL_IMAGE_REF"),
            "image_id": os.environ.get("FOOTBALL_IMAGE_ID"),
            "runtime": {
                "spark": spark.version, "python": platform.python_version(),
                "java": spark._jvm.java.lang.System.getProperty("java.version"),
                "machine": platform.machine(),
                "packages": {p: version(p) for p in ["graphframes-py", "numpy", "typing_extensions"]},
            },
            "validation_counts": counts,
            "summary": summary.asDict(),
            "notes": [
                "All 74 source column names retained; numeric source columns converted to integers.",
                "Club and national-team identifiers normalized to strings, with trailing .0 removed.",
                "Use *_eur for money; original monetary text is retained. Wage period unverified.",
                "Age uses snapshot_date, not the current date. Year-only contracts have no invented day.",
                "Missing optional fields retained as null. Missing trait lists are null, not empty lists.",
                "LDM position token retained and flagged; no position-group mapping imposed.",
                "Zero values are retained; use has_positive_value for price-based comparisons.",
                "Group leagues by club_league_id, not club_league_name.",
                "This is local Parquet, not an Iceberg table. HDFS/Iceberg publication is a separate step.",
                "Dataset redistribution terms remain unverified. Keep player data outside Git.",
            ],
        }
        release = publish_release(spark, players, project_root, args.release, manifest)
        print(f"Release ready: {release.relative_to(project_root)}")
        print(f"Read data from: {release.relative_to(project_root)}/players.parquet")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
