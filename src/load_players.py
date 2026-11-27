"""Load a verified local release into Iceberg once, then verify every record.

Default destination: football.recruitment.players, stored on project HDFS.
An existing table must match the release's provenance, schema and records.
This script never appends, overwrites, replaces or drops an existing table.
"""

import argparse
import hashlib
import json
import re
from functools import reduce
from operator import and_
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType

from clean_players import EXPECTED_SOURCE_SHA256, sha256_file


WAREHOUSE = "hdfs://namenode:8020/football/warehouse"
KEY = ["player_id", "snapshot_date"]


def require(condition, message):
    if not condition:
        raise ValueError(message)


def schema_signature(schema):
    # Parquet/Iceberg may relax nullability; column order and value types must match.
    return [(field.name, field.dataType.simpleString()) for field in schema]


def verified_release(project_root, release_name):
    release = project_root / "data/processed" / release_name
    manifest_path = release / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    require(manifest["release"] == release_name, "Release name differs from manifest.")
    require(manifest["source_sha256"] == EXPECTED_SOURCE_SHA256, "Unreviewed source snapshot.")
    require(manifest["primary_key"] == KEY, "Unexpected release primary key.")
    require(manifest["output_rows"] > 0, "The release is empty.")
    checks = manifest.get("validation_counts", {})
    require(bool(checks) and all(value == 0 for value in checks.values()),
            "The release has failed or missing validation results.")

    raw = project_root / "data/raw/new-players-data-full.csv"
    require(raw.stat().st_size == manifest["source_bytes"], "Raw CSV size changed.")
    require(sha256_file(raw) == manifest["source_sha256"], "Raw CSV checksum changed.")
    require(sha256_file(project_root / "src/clean_players.py") == manifest["cleaning_script_sha256"],
            "Cleaning code changed since export; create a new verified release first.")

    entries = manifest.get("parquet_files", [])
    require(bool(entries), "No Parquet files recorded in the release manifest.")
    files = []
    for entry in entries:
        relative = Path(entry["path"])
        require(not relative.is_absolute() and ".." not in relative.parts
                and relative.parts[0] == "players.parquet" and relative.suffix == ".parquet",
                "Invalid Parquet path in manifest.")
        path = release / relative
        require(path.stat().st_size == entry["bytes"], f"Parquet size changed: {relative}")
        require(sha256_file(path) == entry["sha256"], f"Parquet checksum changed: {relative}")
        files.append(path)
    require(len(files) == len(set(files)), "Duplicate file entries in manifest.")
    require(set(files) == set((release / "players.parquet").rglob("*.parquet")),
            "Parquet file inventory differs from manifest.")

    schema = StructType.fromJson(json.loads((release / "schema.json").read_text(encoding="utf-8")))
    require(len(schema) == manifest["output_columns"], "Schema column count differs from manifest.")
    print("Local release checksums: passed")
    return manifest, schema, files, sha256_file(manifest_path)


def check_existing_properties(spark, table_name, expected_properties):
    properties = {row.key: row.value for row in spark.sql(f"SHOW TBLPROPERTIES {table_name}").collect()}
    differences = [key for key, value in expected_properties.items() if properties.get(key) != value]
    require(not differences,
            f"Existing table provenance differs ({', '.join(differences)}). "
            "Existing data retained; review the release or choose a new --table name.")


def verify_iceberg(spark, table_name, expected, expected_rows):
    table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
        spark._jsparkSession, table_name
    )
    table.refresh()
    require(table.currentSnapshot() is not None, "Iceberg table has no committed snapshot.")
    snapshot_id = table.currentSnapshot().snapshotId()
    location = table.location()
    metadata = table.operations().current().metadataFileLocation()
    require(location.startswith(WAREHOUSE + "/"), "Table location is outside project HDFS.")
    require(metadata.startswith(location + "/metadata/"), "Iceberg metadata is outside the table.")

    # Pin the comparison to one snapshot, including when checking an existing table.
    actual = (spark.read.format("iceberg").option("snapshot-id", str(snapshot_id))
              .load(table_name))
    require(schema_signature(actual.schema) == schema_signature(expected.schema),
            "Iceberg schema differs from the local release.")
    require(actual.count() == expected_rows, "Iceberg row count differs from the local release.")
    print(f"Iceberg row count verified: {expected_rows}", flush=True)
    # Full outer join proves every input key exists on both sides. Null-safe
    # equality then compares every value, including decimals, dates and arrays.
    # Together with the equal row counts and unique input keys, this also rules
    # out extra or duplicated output records.
    expected_alias, actual_alias = expected.alias("source"), actual.alias("saved")
    key_match = reduce(and_, [F.col(f"source.{key}") == F.col(f"saved.{key}") for key in KEY])
    joined = expected_alias.join(actual_alias, key_match, "full_outer")
    values_match = reduce(and_, [
        F.col(f"source.{name}").eqNullSafe(F.col(f"saved.{name}"))
        for name in expected.columns
    ])
    mismatches = joined.filter(
        F.col("source.player_id").isNull() | F.col("saved.player_id").isNull() | ~values_match
    )
    require(mismatches.limit(1).count() == 0, "Iceberg records differ from the local release.")

    files = (spark.read.format("iceberg").option("snapshot-id", str(snapshot_id))
             .load(f"{table_name}.files").select("file_path").collect())
    require(bool(files) and all(row.file_path.startswith(location + "/data/") for row in files),
            "An Iceberg data file is missing or outside the table's HDFS data directory.")
    table.refresh()
    require(table.currentSnapshot().snapshotId() == snapshot_id,
            "Table changed during verification; rerun the check.")
    print("Iceberg read-back: schema, row count and all records match")
    print(f"Table: {table_name}")
    print(f"Rows: {expected_rows}")
    print(f"Columns: {len(actual.columns)}")
    print(f"Snapshot ID: {snapshot_id}")
    print(f"HDFS table location: {location}")
    print(f"HDFS metadata file: {metadata}")
    print(f"HDFS data files: {len(files)}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", default="players_v1", help="Local folder under data/processed")
    parser.add_argument("--table", default="players", help="Table name within football.recruitment")
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", args.release):
        parser.error("--release must contain only letters, digits, underscores or hyphens")
    if not re.fullmatch(r"[a-z][a-z0-9_]*", args.table):
        parser.error("--table must start with a lowercase letter and contain only a-z, 0-9 or _")

    project_root = Path(__file__).resolve().parents[1]
    manifest, schema, paths, manifest_hash = verified_release(project_root, args.release)
    table_name = f"football.recruitment.{args.table}"
    schema_hash = hashlib.sha256(json.dumps(schema_signature(schema)).encode()).hexdigest()
    provenance = {
        "recruitment.release": args.release,
        "recruitment.source.sha256": manifest["source_sha256"],
        "recruitment.cleaning.sha256": manifest["cleaning_script_sha256"],
        "recruitment.schema.sha256": schema_hash,
        "recruitment.rows": str(manifest["output_rows"]),
        "recruitment.snapshot_dates": json.dumps(manifest["snapshot_dates"]),
        "recruitment.primary_key": ",".join(KEY),
    }
    spark = SparkSession.builder.appName("FootballPlayerImport").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    players = None
    try:
        require(spark.conf.get("spark.sql.catalog.football.warehouse").rstrip("/") == WAREHOUSE,
                "Unexpected Iceberg warehouse configuration.")
        # HDFS is the default filesystem. Explicit file: URIs select verified local files.
        players = spark.read.parquet(*[path.as_uri() for path in paths]).cache()
        require(schema_signature(players.schema) == schema_signature(schema),
                "Local Parquet schema differs from the release schema.")
        count = players.count()
        require(count == manifest["output_rows"], "Local Parquet row count differs from manifest.")
        invalid_keys = players.filter(
            F.col("player_id").isNull() | ~F.col("player_id").rlike(r"^[0-9]{6}$")
            | F.col("snapshot_date").isNull()
        ).count()
        require(invalid_keys == 0, "Local release contains missing or invalid primary keys.")
        duplicates = players.groupBy(*KEY).count().filter(F.col("count") > 1).count()
        require(duplicates == 0, "Local release contains duplicate player/snapshot keys.")
        dates = sorted(str(row.snapshot_date) for row in players.select("snapshot_date").distinct().collect())
        require(dates == manifest["snapshot_dates"], "Snapshot dates differ from manifest.")
        print(f"Verified input rows: {count}")
        print(f"Duplicate player/snapshot keys: {duplicates}")

        if spark.catalog.tableExists(table_name):
            check_existing_properties(spark, table_name, provenance)
            print("Existing table found; verifying without writing.")
        else:
            spark.sql("CREATE NAMESPACE IF NOT EXISTS football.recruitment")
            writer = (players.coalesce(1).sortWithinPartitions(*KEY).writeTo(table_name)
                      .using("iceberg").partitionedBy("snapshot_date")
                      .tableProperty("format-version", "2"))
            for key, value in provenance.items():
                writer = writer.tableProperty(key, value)
            # Record the exact first import as well as the stable logical-release identity.
            writer = writer.tableProperty("recruitment.import_manifest.sha256", manifest_hash)
            writer = writer.tableProperty("recruitment.loader.sha256", sha256_file(__file__))
            writer.create()
            print(f"Created Iceberg table: {table_name}")

        verify_iceberg(spark, table_name, players, count)
        print("PASS: cleaned players are verified in Iceberg on HDFS.")
    finally:
        if players is not None:
            players.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
