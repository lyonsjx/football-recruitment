from pathlib import Path

from pyspark.sql import SparkSession, functions as F


def main():
    project_root = Path(__file__).resolve().parents[1]
    csv_path = project_root / "data/raw/new-players-data-full.csv"

    spark = (
        SparkSession.builder
        .appName("FootballRecruitmentProfile")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        players = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .option("multiLine", True)
            .option("escape", '"')
            .csv(str(csv_path))
            .cache()
        )

        row_count = players.count()
        distinct_count = players.dropDuplicates().count()

        missing_counts = players.agg(*[
            F.coalesce(
                F.sum(F.when(
                    F.col(name).isNull() | (F.trim(F.col(name)) == ""),
                    1
                ).otherwise(0)),
                F.lit(0)
            ).alias(name)
            for name in players.columns
        ]).first().asDict()

        print(f"\nSpark version: {spark.version}")
        print(f"Rows: {row_count}")
        print(f"Columns: {len(players.columns)}")
        print(f"Exact duplicate copies: {row_count - distinct_count}")
        print(f"Distinct rows: {distinct_count}")
        print(f"Total missing cells: {sum(missing_counts.values())}")

        complete_columns = sum(count == 0 for count in missing_counts.values())
        print(f"Columns with no missing values: {complete_columns}")
        print("\nColumns with missing values:")
        print(f"{'Column':<30} {'Missing':>8} {'Percent':>9}")

        for name, count in sorted(
            missing_counts.items(), key=lambda item: (-item[1], item[0])
        ):
            if count > 0:
                percentage = 100 * count / row_count
                print(f"{name:<30} {count:>8} {percentage:>8.2f}%")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
