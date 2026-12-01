#!/usr/bin/env python3
"""Compare independent fresh fits by player ID, ignoring CSV row order."""
import argparse, csv, hashlib, json
from pathlib import Path

ROOT = Path(__file__).resolve().parent
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('first_run')
parser.add_argument('second_run')
args = parser.parse_args()


def rows(run, filename):
    with (ROOT / 'runs' / run / 'tables' / filename).open(encoding='utf-8-sig', newline='') as f:
        data = list(csv.DictReader(f))
    result = {r['player_id']: r for r in data}
    assert len(result) == len(data), 'Duplicate IDs'
    return result


first = json.loads((ROOT / 'runs' / args.first_run / 'evidence/run.json').read_text())
second = json.loads((ROOT / 'runs' / args.second_run / 'evidence/run.json').read_text())
assert first['status'] == second['status'] == 'complete'
assert first['mode'] == second['mode'] == 'train'
for key in ['source_sha256', 'image_id', 'script_sha256', 'spark_config_sha256']:
    assert first[key] == second[key], ('Inputs/runtime differ', key)
a = rows(args.first_run, 'step3_assignments.csv')
b = rows(args.second_run, 'step3_assignments.csv')
v = rows(args.first_run, 'step4_valuation.csv')
w = rows(args.second_run, 'step4_valuation.csv')
assert a.keys() == b.keys() == v.keys() == w.keys()
assignment_changes = [pid for pid in a if a[pid] != b[pid]]
valuation_changes = [pid for pid in v if v[pid] != w[pid]]
result = {'runs': [args.first_run, args.second_run], 'players': len(a),
          'identical_assignments': not assignment_changes, 'assignment_changes': assignment_changes,
          'identical_valuations': not valuation_changes, 'valuation_changes': valuation_changes,
          'flagged_first': sum(r['undervalued'].lower() == 'true' for r in v.values()),
          'flagged_second': sum(r['undervalued'].lower() == 'true' for r in w.values()),
          'assignment_sha256': hashlib.sha256(json.dumps(a, sort_keys=True).encode()).hexdigest(),
          'valuation_sha256': hashlib.sha256(json.dumps(v, sort_keys=True).encode()).hexdigest(),
          'scope': 'Two fresh fits in the same pinned runtime; not a cross-version guarantee'}
(ROOT / 'verification').mkdir(exist_ok=True)
(ROOT / 'verification/training_repeatability.json').write_text(json.dumps(result, indent=2))
print(json.dumps(result, indent=2))
assert not assignment_changes and not valuation_changes
