import hashlib, json
from pathlib import Path
from decimal import Decimal
from importlib.metadata import version
from runtime import session, RUN_DIR, HDFS_BASE, MODE
from money import euro_amount

manifest = json.loads(Path('/verify/manifest.json').read_text())
source_hash = hashlib.sha256(Path('/input/source.csv').read_bytes()).hexdigest()
assert source_hash == manifest['source_sha256'], 'Source changed: review and create a new baseline explicitly'
if MODE == 'reference':
    for file, expected in manifest['reference_sha256'].items():
        assert hashlib.sha256((Path('/verify') / file).read_bytes()).hexdigest() == expected, file
spark = session('PrepareCorrectedReproduction')
spark.sparkContext.setLogLevel('WARN')
assert spark.version == '3.5.9'
assert '1.11.0' in spark._jvm.org.apache.iceberg.IcebergBuild.version()
assert version('graphframes-py') == '0.12.2'
assert spark._jvm.java.lang.System.getProperty('java.version').split('.')[0] == '17'
cases = [('€4.1M', '4100000'), ('€440K', '440000'), ('€1.25M', '1250000'),
         ('€0', '0'), ('123', '123'), ('€0.001M', '1000'), ('€12.5K', '12500'),
         ('invalid', None), ('€4.1MM', None), ('', None), (None, None)]
got = spark.createDataFrame([(str(i), text) for i, (text, _) in enumerate(cases)], ['id', 'value'])
got = {int(r.id): r.euros for r in got.withColumn('euros', euro_amount(got.value)).collect()}
for i, (_, expected) in enumerate(cases):
    assert got[i] == (None if expected is None else Decimal(expected)), (cases[i], got[i])
path = spark._jvm.org.apache.hadoop.fs.Path
fs = path(HDFS_BASE).getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
if fs.exists(path(HDFS_BASE)):
    raise RuntimeError('HDFS run already exists. Use a new run ID; refusing overwrite.')
fs.mkdirs(path(HDFS_BASE + '/raw'))
fs.copyFromLocalFile(False, False, path('file:///input/source.csv'), path(HDFS_BASE + '/raw/source.csv'))
group_exists = spark.catalog.tableExists('football.recruitment.players')
before = {'mode': MODE, 'source_sha256': source_hash, 'hdfs_input': HDFS_BASE + '/raw/source.csv',
          'spark': spark.version, 'master': spark.sparkContext.master,
          'iceberg': spark._jvm.org.apache.iceberg.IcebergBuild.version(),
          'graphframes': version('graphframes-py'), 'money_parser_tests_passed': len(cases),
          'group_table_exists': group_exists,
          'group_rows': spark.table('football.recruitment.players').count() if group_exists else None,
          'group_snapshots': [r.asDict() for r in spark.table('football.recruitment.players.snapshots')
                              .select('snapshot_id', 'operation').orderBy('snapshot_id').collect()] if group_exists else []}
(RUN_DIR / 'evidence/runtime_before.json').write_text(json.dumps(before, indent=2))
print('Input hashes verified; exact money parser passed', len(cases), 'cases; isolated HDFS input created.')
spark.stop()
