"""Isolated run locations. The protected group catalog is never a write target."""
import os, re
from pathlib import Path

RUN_ID = os.environ['EVE_RUN_ID']
MODE = os.environ.get('EVE_MODE', 'train')
if not re.fullmatch(r'[a-z][a-z0-9_]{0,63}', RUN_ID) or MODE not in ('reference', 'train', 'reproduce'):
    raise ValueError('Invalid run ID or mode')
RUN_DIR = Path('/verify/runs') / RUN_ID
OUT = str(RUN_DIR / 'tables')
HDFS_BASE = 'hdfs://namenode:8020/football/corrected_reproduction/' + RUN_ID


def session(name):
    from pyspark.sql import SparkSession
    return (SparkSession.builder.appName(name)
            .config('spark.sql.adaptive.enabled', 'false')
            .config('spark.sql.catalog.fc', 'org.apache.iceberg.spark.SparkCatalog')
            .config('spark.sql.catalog.fc.type', 'hadoop')
            .config('spark.sql.catalog.fc.warehouse', HDFS_BASE + '/warehouse')
            .getOrCreate())
