#!/usr/bin/env python3
"""Fail if a completed run differs from the published submission, including IDs."""
import argparse
import csv
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def table_signature(path):
    with path.open(encoding='utf-8-sig', newline='') as stream:
        reader = csv.DictReader(stream)
        columns = sorted(reader.fieldnames)
        rows = sorted(tuple(row[column] for column in columns) for row in reader)
    payload = json.dumps({'columns': columns, 'rows': rows}, ensure_ascii=False, separators=(',', ':')).encode()
    return {'rows': len(rows), 'sha256': hashlib.sha256(payload).hexdigest()}


def verify(run_id, run_root=None):
    baseline = json.loads((ROOT / 'submission/baseline.json').read_text())
    run = (run_root or ROOT / 'runs') / run_id
    state = json.loads((run / 'evidence/run.json').read_text())
    assert state['status'] == 'complete' and state['scope'] == 'all'
    assert state['mode'] in ('train', 'reproduce')
    assert state['source_sha256'] == baseline['source_sha256']
    checks = []
    for name, expected in baseline['tables'].items():
        actual = table_signature(run / 'tables' / name)
        checks.append({'table': name, 'expected': expected, 'actual': actual, 'matches': actual == expected})
    with (run / 'tables/step4_valuation.csv').open(encoding='utf-8-sig') as stream:
        values = list(csv.DictReader(stream))
    ids = sorted(row['player_id'] for row in values if row['undervalued'].lower() == 'true')
    id_hash = hashlib.sha256('\n'.join(ids).encode()).hexdigest()
    result = {'baseline': baseline['baseline_id'], 'run_id': run_id, 'mode': state['mode'],
              'tables_checked': len(checks), 'tables': checks, 'flags': len(ids),
              'flagged_ids_sha256': id_hash,
              'exact_flagged_ids_match': id_hash == baseline['flagged_ids_sha256'],
              'scope': 'Exact exported values and player IDs; CSV row/column ordering ignored. No flags are altered.'}
    result['status'] = 'pass' if all(c['matches'] for c in checks) and result['exact_flagged_ids_match'] else 'fail'
    (run / 'evidence/submission_check.json').write_text(json.dumps(result, indent=2) + '\n')
    print(json.dumps({k: v for k, v in result.items() if k != 'tables'}, indent=2))
    if result['status'] != 'pass':
        print('Mismatched tables:', [c['table'] for c in checks if not c['matches']])
        raise SystemExit(1)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('run_id')
    args = parser.parse_args()
    verify(args.run_id)
