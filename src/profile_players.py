from pathlib import Path

from pyspark.sql import SparkSession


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
        )

        print(f"\nSpark version: {spark.version}")
        print(f"Rows: {players.count()}")
        print(f"Columns: {len(players.columns)}")

        print("\nColumn names:")
        for number, name in enumerate(players.columns, start=1):
            print(f"{number:02d}. {name}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
