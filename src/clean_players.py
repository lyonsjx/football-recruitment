"""Inspect deduplication, identity, monetary and date conversions with Spark.

Preserves all source columns and adds typed columns. This stage writes no data.
"""

from pathlib import Path

from pyspark.sql import SparkSession, functions as F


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


def main():
    project_root = Path(__file__).resolve().parents[1]
    csv_path = project_root / "data/raw/new-players-data-full.csv"
    spark = (
        SparkSession.builder.appName("FootballRecruitmentCleaning")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.ansi.enabled", "false")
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
        players = add_typed_fields(
            raw.dropDuplicates().withColumn("player_id", player_id)
        ).cache()
        player_count = players.count()

        problems = {
            "Missing player IDs": F.col("player_id").isNull(),
            "Missing/invalid snapshot dates": F.col("snapshot_date").isNull(),
            "Missing/invalid birth dates": F.col("birth_date").isNull(),
            "Birth dates after snapshot": F.col("birth_date") > F.col("snapshot_date"),
        }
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

        counts = players.agg(*[
            F.sum(F.when(condition, 1).otherwise(0)).alias(label)
            for label, condition in problems.items()
        ]).first().asDict()
        counts["Duplicate player/snapshot keys"] = (
            players.groupBy("player_id", "snapshot_date")
            .count().filter(F.col("count") > 1).count()
        )

        print(f"\nInput rows: {raw_count}")
        print(f"Exact duplicate copies removed: {raw_count - player_count}")
        print(f"Rows after exact deduplication: {player_count}")
        print("\nValidation:")
        for label, count in counts.items():
            print(f"{label}: {count}")
        if any(counts.values()):
            raise ValueError("Validation failed; review source values before continuing.")

        summary = players.agg(
            F.min("age_at_snapshot").alias("age_min"),
            F.max("age_at_snapshot").alias("age_max"),
            F.sum(F.col("value_is_zero").cast("int")).alias("zero_values"),
            F.sum(F.col("wage_is_zero").cast("int")).alias("zero_wages"),
            F.sum(F.col("contract_before_snapshot").cast("int")).alias("past_contracts"),
        ).first()
        print(f"\nAge range at snapshot: {summary.age_min}-{summary.age_max}")
        print(f"Zero player values retained and flagged: {summary.zero_values}")
        print(f"Zero wages retained and flagged: {summary.zero_wages}")
        print(f"Contract values before snapshot flagged: {summary.past_contracts}")
        print("Money and date checks passed. No output dataset written yet.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
