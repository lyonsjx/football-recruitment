"""Check Spark, HDFS, Iceberg and GraphFrames using a tiny synthetic graph.

Creates two small Iceberg tables in football.setup_checks on first use.
Reruns verify and reuse those tables; existing data is never overwritten.
No player data is read. Graph checkpoints are temporary and unique to each run.
"""

from importlib.metadata import version
from uuid import uuid4

from graphframes import GraphFrame
from pyspark.sql import SparkSession


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def ensure_fixture(spark, table_name, expected, warehouse):
    if not spark.catalog.tableExists(table_name):
        (expected.writeTo(table_name).using("iceberg")
         .tableProperty("format-version", "2").create())
        print(f"Created test table: {table_name}")
    else:
        print(f"Reusing test table: {table_name}")
    actual = spark.table(table_name).select(expected.columns)
    require(
        [(f.name, f.dataType.simpleString()) for f in actual.schema]
        == [(f.name, f.dataType.simpleString()) for f in expected.schema],
        f"Unexpected schema in {table_name}; no data was overwritten.",
    )
    require(
        not expected.exceptAll(actual).limit(1).count()
        and not actual.exceptAll(expected).limit(1).count(),
        f"Unexpected records in {table_name}; no data was overwritten.",
    )
    snapshots = spark.table(f"{table_name}.snapshots").count()
    files = spark.table(f"{table_name}.files").select("file_path").collect()
    require(snapshots > 0 and len(files) > 0, "Iceberg snapshots/data files are missing.")
    require(all(row.file_path.startswith(warehouse + "/") for row in files),
            "An Iceberg data file is outside the HDFS warehouse.")
    details = spark.sql(f"DESCRIBE TABLE EXTENDED {table_name}").collect()
    location = next(row.data_type for row in details if row.col_name == "Location")
    require(location.startswith(warehouse + "/"), "Table metadata is outside HDFS.")
    print(f"Iceberg location: {location}")
    return actual


def main():
    spark = SparkSession.builder.appName("FootballStackCheck").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    checkpoint_path = f"hdfs://namenode:8020/football/checkpoints/setup_{uuid4().hex}"
    graph_result = None
    try:
        warehouse = spark.conf.get("spark.sql.catalog.football.warehouse").rstrip("/")
        require(warehouse == "hdfs://namenode:8020/football/warehouse", "Unexpected warehouse.")
        require(spark.version == "3.5.9", "Unexpected Spark version.")
        require(version("graphframes-py") == "0.12.2", "Unexpected GraphFrames Python version.")
        iceberg_version = spark._jvm.org.apache.iceberg.IcebergBuild.version()
        require(iceberg_version == "1.11.0", "Unexpected Iceberg runtime version.")
        print(f"Spark version: {spark.version}")
        print(f"Iceberg version: {iceberg_version}")
        print(f"GraphFrames Python version: {version('graphframes-py')}")
        print(f"Warehouse: {warehouse}")

        vertices = spark.createDataFrame([("a",), ("b",), ("c",), ("d",)], "id string")
        edges = spark.createDataFrame([("a", "b"), ("b", "c"), ("c", "a")], "src string, dst string")
        spark.sql("CREATE NAMESPACE IF NOT EXISTS football.setup_checks")
        vertices = ensure_fixture(spark, "football.setup_checks.vertices", vertices, warehouse)
        edges = ensure_fixture(spark, "football.setup_checks.edges", edges, warehouse)
        require(vertices.count() == 4 and edges.count() == 3, "Wrong fixture row counts.")
        print("Iceberg read-back: 4 vertices, 3 edges")

        # Check Spark's HLL aggregate with the DataSketches version GraphFrames needs.
        estimate = vertices.selectExpr("hll_sketch_estimate(hll_sketch_agg(id)) AS n").first().n
        require(estimate == 4, "Spark HLL compatibility check failed.")
        print("Spark SQL compatibility check: passed")

        spark.sparkContext.setCheckpointDir(checkpoint_path)
        graph = GraphFrame(vertices, edges)
        triangle_count = graph.find("(a)-[ab]->(b); (b)-[bc]->(c); (c)-[ca]->(a)").count()
        require(triangle_count == 3, "GraphFrames motif check failed.")
        graph_result = graph.connectedComponents(algorithm="two_phase")
        components = graph_result.select("component").distinct().count()
        require(components == 2, "GraphFrames connected-components check failed.")
        ranked = graph.pageRank(resetProbability=0.15, maxIter=3).vertices
        ranks = ranked.select("id", "pagerank").collect()
        require(len(ranks) == 4 and all(r.pagerank > 0 for r in ranks), "GraphFrames PageRank check failed.")
        print(f"GraphFrames motif matches: {triangle_count}")
        print(f"GraphFrames connected components: {components}")
        print(f"GraphFrames PageRank vertices: {len(ranks)}")
        print("PASS: Spark + HDFS + Iceberg + GraphFrames work together.")
    finally:
        if graph_result is not None:
            graph_result.unpersist()
        # Remove only this invocation's generated checkpoint directory.
        try:
            path = spark._jvm.org.apache.hadoop.fs.Path(checkpoint_path)
            fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
            if fs.exists(path):
                require(fs.delete(path, True), "Could not remove this run's checkpoints.")
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
