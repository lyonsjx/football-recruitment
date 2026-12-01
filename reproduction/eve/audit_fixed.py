#!/usr/bin/env python3
"""Independent stdlib audit; this is a local check, separate from course-tool execution."""
import argparse, collections, csv, hashlib, json
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('source_csv', type=Path)
parser.add_argument('--run-id', required=True)
args = parser.parse_args()
run = ROOT / 'runs' / args.run_id


def read(path):
    with path.open(encoding='utf-8-sig', newline='') as f:
        return list(csv.DictReader(f))


def exact_euros(text):
    text = text.removeprefix('€')
    multiplier = 1000000 if text.endswith('M') else 1000 if text.endswith('K') else 1
    value = Decimal(text[:-1] if multiplier > 1 else text) * multiplier
    assert value == value.to_integral_value()
    return int(value)


raw = read(args.source_csv)
unique = list({tuple(r.values()): r for r in raw}.values())
clean = [r for r in unique if r['club_league_id'] and r['best_position'] != 'GK' and exact_euros(r['value']) > 0]
source = {r['player_slug'] + '_' + r['dob'].replace('-', ''): r for r in clean}
v = read(run / 'tables/step4_valuation.csv')
original = {r['player_id']: r for r in read(ROOT / 'reference/tables/step4_valuation.csv')}
assert len(v) == len(source) == len({r['player_id'] for r in v})
assert set(source) == set(original) == {r['player_id'] for r in v}
values = {pid: exact_euros(r['value']) for pid, r in source.items()}
currency_changes = []
for row in v:
    pid = row['player_id']
    assert int(row['value_eur']) == values[pid]
    assert row['archetype'] == original[pid]['archetype'], 'This audit expects reference mode'
    old = int(original[pid]['value_eur'])
    if old != values[pid]:
        currency_changes.append({'player_id': pid, 'name': row['name'], 'source_value': source[pid]['value'],
                                 'before_eur': old, 'after_eur': values[pid], 'change_eur': values[pid] - old})

tiers = {r['league_id']: int(r['tier']) for r in read(run / 'tables/step5_league_tiers.csv')}
records = {r['player_id']: r for r in v}
b_actual = {r['player_id']: r for r in read(run / 'tables/audit_valuation_league.csv')}


def peer_audit(by_tier=False):
    cells = collections.defaultdict(list)
    for pid, row in records.items():
        tier = tiers.get(row['league_id']) if by_tier else 0
        if by_tier and tier is None:
            continue
        cells[(row['archetype'], int(row['overall_rating']), int(row['age']), tier)].append(pid)
    med_changes, flags_changed, eligible, flagged, checked = [], [], 0, 0, 0
    for pid, row in records.items():
        tier = tiers.get(row['league_id']) if by_tier else 0
        if by_tier and tier is None:
            continue
        peers = []
        rating, age = int(row['overall_rating']), int(row['age'])
        for o in range(rating - 2, rating + 3):
            for a in range(age - 2, age + 3):
                peers.extend(q for q in cells[(row['archetype'], o, a, tier)] if q != pid)
        amounts = sorted(values[q] for q in peers)
        median = amounts[(len(amounts) - 1) // 2] if amounts else None
        flag = len(peers) >= 10 and median is not None and values[pid] * 4 < median * 3
        actual = b_actual[pid] if by_tier else row
        suffix = '_b' if by_tier else ''
        assert int(actual['n_peers' + suffix]) == len(peers), pid
        median_column = 'peer_median_value_b' if by_tier else 'peer_median_value'
        actual_median = int(actual[median_column]) if actual[median_column] else None
        assert actual_median == median, (pid, median_column, actual_median, median)
        assert (actual['undervalued' + suffix].lower() == 'true') == flag, pid
        eligible += len(peers) >= 10
        flagged += flag
        checked += 1
        if not by_tier:
            old = original[pid]
            if (old['undervalued'].lower() == 'true') != flag:
                flags_changed.append(pid)
            old_median = int(old['peer_median_value']) if old['peer_median_value'] else None
            if old_median != median:
                med_changes.append({'player_id': pid, 'before_eur': old_median, 'after_eur': median})
    return {'players_checked': checked, 'eligible': eligible, 'flagged': flagged,
            'all_exact_peer_counts_medians_flags_match_spark': True,
            **({'flag_changes_from_original': flags_changed, 'changed_peer_medians': med_changes} if not by_tier else {})}


def compare(name, keys):
    old_rows = read(ROOT / 'reference/tables' / name)
    new_rows = read(run / 'tables' / name)
    a = {tuple(r[k] for k in keys): r for r in old_rows}
    b = {tuple(r[k] for k in keys): r for r in new_rows}
    assert len(a) == len(old_rows) and len(b) == len(new_rows), ('Nonunique comparison key', name)
    changes = []
    for key in sorted(a.keys() & b.keys()):
        for col in a[key]:
            x, y = a[key][col], b[key][col]
            if x == y:
                continue
            try:
                if abs(Decimal(x) - Decimal(y)) <= Decimal('1e-10'):
                    continue
            except Exception:
                pass
            changes.append({'key': key, 'field': col, 'before': x, 'after': y})
    missing, extra = sorted(a.keys() - b.keys()), sorted(b.keys() - a.keys())
    return {'file': name, 'rows_before': len(a), 'rows_after': len(b), 'missing_keys': missing,
            'extra_keys': extra, 'changes': changes, 'unchanged': not (changes or missing or extra)}


comparisons = []
for name, keys in [
    ('step2_cleaning_funnel.csv', ['step']), ('step2_leagues.csv', ['league_id']),
    ('step3_cluster_summary.csv', ['archetype']), ('step4_threshold_sensitivity.csv', ['cutoff']),
    ('step5_league_tiers.csv', ['league_id']), ('step5_version_comparison.csv', ['players_compared']),
    ('step5_ratios.csv', ['player_id']), ('step6_regression.csv', ['term']),
    ('step6_future_vs_current.csv', ['rating']), ('step7_graph_stats.csv', ['nodes']),
    ('step7_candidates.csv', ['star', 'name']), ('step7b_recommended.csv', ['star', 'rule']),
    ('step7b_uniqueness.csv', ['name']), ('step7b_ego_nodes.csv', ['star', 'name']),
    ('step7b_ego_edges.csv', ['star', 'src_name', 'dst_name'])]:
    comparisons.append(compare(name, keys))
result = {'mode': 'Independent local Python audit, checked against actual course-tool outputs',
          'raw_rows': len(raw), 'columns': len(raw[0]), 'exact_duplicates': len(raw) - len(unique),
          'cleaned': len(clean), 'currency_changes': currency_changes,
          'total_currency_correction_eur': sum(r['change_eur'] for r in currency_changes),
          'baseline_peers': peer_audit(), 'league_tier_peers': peer_audit(True), 'comparisons': comparisons}
(run / 'evidence/independent_fix_audit.json').write_text(json.dumps(result, indent=2, ensure_ascii=False))
print(json.dumps({'raw': result['raw_rows'], 'duplicates': result['exact_duplicates'], 'cleaned': result['cleaned'],
                  'corrected_currency_rows': len(currency_changes), 'total_correction_eur': result['total_currency_correction_eur'],
                  'baseline_flagged': result['baseline_peers']['flagged'],
                  'changed_flags': len(result['baseline_peers']['flag_changes_from_original']),
                  'changed_peer_medians': len(result['baseline_peers']['changed_peer_medians']),
                  'comparisons': [{k: c[k] for k in ['file', 'unchanged']} for c in comparisons]}, indent=2))
