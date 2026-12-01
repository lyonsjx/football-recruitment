import csv, json
from runtime import session, RUN_DIR, HDFS_BASE, MODE

spark = session('VerifyCorrectedReproduction')
spark.sparkContext.setLogLevel('WARN')
before = json.loads((RUN_DIR / 'evidence/runtime_before.json').read_text())
assert spark.catalog.tableExists('football.recruitment.players') == before.get('group_table_exists', True)
if before.get('group_table_exists', True):
    snapshots = [r.asDict() for r in spark.table('football.recruitment.players.snapshots')
                 .select('snapshot_id', 'operation').orderBy('snapshot_id').collect()]
    assert snapshots == before['group_snapshots']
    assert spark.table('football.recruitment.players').count() == before['group_rows']
evidence = {'mode': MODE, 'protected_group_table_unchanged': True, 'runtime': before, 'tables': {}}
for name in ['players', 'leagues', 'player_features', 'valuation', 'league_strength',
             'valuation_league', 'similarity_edges', 'replacement_candidates']:
    table = 'fc.run.' + name
    if not spark.catalog.tableExists(table):
        continue
    paths = spark.table(table + '.files').select('file_path').collect()
    assert paths and all(r.file_path.startswith(HDFS_BASE + '/warehouse/') for r in paths)
    evidence['tables'][name] = {'rows': spark.table(table).count(), 'sample_hdfs_file': paths[0].file_path,
        'snapshots': [r.asDict() for r in spark.table(table + '.snapshots').select('snapshot_id', 'operation').collect()]}
    if name in ['players', 'valuation_league']:
        df = spark.table(table).orderBy('player_id')
        with (RUN_DIR / 'tables' / ('audit_' + name + '.csv')).open('w', newline='') as f:
            w = csv.writer(f); w.writerow(df.columns); w.writerows([list(r) for r in df.collect()])
if spark.catalog.tableExists('fc.run.valuation'):
    evidence['valuation_counts'] = spark.sql('''SELECT COUNT(*) AS players,
        SUM(CASE WHEN n_peers >= 10 THEN 1 ELSE 0 END) AS eligible,
        SUM(CASE WHEN undervalued THEN 1 ELSE 0 END) AS undervalued FROM fc.run.valuation''').first().asDict()
(RUN_DIR / 'evidence/course_execution.json').write_text(json.dumps(evidence, indent=2))
print('Verified actual HDFS/Iceberg outputs and unchanged protected group table.', evidence.get('valuation_counts'))
spark.stop()
