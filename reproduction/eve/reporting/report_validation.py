"""Read saved outputs and validate the baseline used by the report; never run Spark."""
import csv
import hashlib
import json
from pathlib import Path


def table_signature(path):
    with path.open(encoding='utf-8-sig', newline='') as stream:
        reader = csv.DictReader(stream)
        columns = sorted(reader.fieldnames)
        records = sorted(tuple(row[column] for column in columns) for row in reader)
    payload = json.dumps({'columns': columns, 'rows': records}, ensure_ascii=False,
                         separators=(',', ':')).encode()
    return {'rows': len(records), 'sha256': hashlib.sha256(payload).hexdigest()}


def validate_saved_run(root, run_id):
    root = Path(root)
    baseline = json.loads((root / 'submission/baseline.json').read_text())
    run = root / 'runs' / run_id
    course = json.loads((run / 'evidence/course_execution.json').read_text())
    reloads = json.loads((run / 'evidence/model_reload.json').read_text())
    clustering = json.loads((run / 'evidence/clustering.json').read_text())
    checks = []
    for name, expected in baseline['tables'].items():
        actual = table_signature(run / 'tables' / name)
        checks.append({'table': name, 'expected': expected, 'actual': actual,
                       'matches': actual == expected})
    with (run / 'tables/step4_valuation.csv').open(encoding='utf-8-sig', newline='') as stream:
        ids = sorted(row['player_id'] for row in csv.DictReader(stream)
                     if row['undervalued'].lower() == 'true')
    digest = hashlib.sha256('\n'.join(ids).encode()).hexdigest()
    result = {
        'run_id': run_id, 'mode': course['mode'], 'baseline': baseline['baseline_id'],
        'source_sha256': course['runtime']['source_sha256'],
        'source_matches': course['runtime']['source_sha256'] == baseline['source_sha256'],
        'tables_checked': len(checks), 'tables': checks,
        'flags': len(ids), 'flagged_ids_sha256': digest,
        'expected_flagged_ids_sha256': baseline['flagged_ids_sha256'],
        'exact_flagged_ids_match': digest == baseline['flagged_ids_sha256'],
        'model_reload': reloads,
        'model_assignment_rows': sum(x['rows'] for x in reloads),
        'model_assignment_mismatches': sum(x['assignment_mismatches'] for x in reloads),
        'iceberg_tables': len(course['tables']),
        'scope': 'Read-only comparison of saved output records and player IDs. No analysis is rerun or flags changed.',
    }
    passed = (result['source_matches'] and course['mode'] in ('train', 'reproduce')
              and clustering['mode'] == course['mode']
              and {x['group'] for x in reloads} == {'DEF', 'MID', 'FWD'}
              and all(x['scaler_reloaded'] and x['kmeans_reloaded'] for x in reloads)
              and result['model_assignment_rows'] == course['valuation_counts']['players']
              and result['model_assignment_mismatches'] == 0
              and all(x['matches'] for x in checks) and result['exact_flagged_ids_match'])
    result['status'] = 'pass' if passed else 'fail'
    if not passed:
        failed = [x['table'] for x in checks if not x['matches']]
        raise ValueError(f'Report baseline validation failed for {run_id}; differing tables: {failed}; '
                         f'exact flagged IDs match: {result["exact_flagged_ids_match"]}')
    return result
