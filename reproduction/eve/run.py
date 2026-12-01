#!/usr/bin/env python3
"""Run in the existing course stack. No build, install, or group-code mutation."""
import argparse, datetime, fcntl, hashlib, json, os, re, subprocess, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('source_csv', type=Path)
parser.add_argument('--run-id', required=True, help='New lowercase identifier; an existing run is refused')
parser.add_argument('--mode', choices=['reference', 'train', 'reproduce'], default='train',
                    help='train (default): refit the submission; reproduce: score published models; reference: historical Eve comparison')
parser.add_argument('--allow-runtime-change', action='store_true',
                    help='Permit a rebuilt image with the required library versions; record its ID and still require baseline checks')
parser.add_argument('--through', choices=['step3', 'step4', 'all'], default='all')
args = parser.parse_args()
run_lock = (ROOT / '.runner.lock').open('a')
try:
    fcntl.flock(run_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    sys.exit('Another package run is active. Run one job at a time to stay within Docker memory.')
if not re.fullmatch(r'[a-z][a-z0-9_]{0,63}', args.run_id):
    parser.error('Run ID must start with a lowercase letter and contain only a-z, 0-9, underscore (64 max)')
source = args.source_csv.expanduser().resolve(strict=True)
manifest = json.loads((ROOT / 'manifest.json').read_text())
if hashlib.sha256(source.read_bytes()).hexdigest() != manifest['source_sha256']:
    sys.exit('Source CSV hash differs from the audited original. Review a new dataset explicitly.')
if args.mode == 'reference':
    for rel, expected in manifest['reference_sha256'].items():
        if hashlib.sha256((ROOT / rel).read_bytes()).hexdigest() != expected:
            sys.exit('Reference file changed: ' + rel)
if args.mode == 'reproduce':
    baseline = json.loads((ROOT / 'submission/baseline.json').read_text())
    for rel, expected in baseline['model_sha256'].items():
        path = ROOT / 'submission' / rel
        if not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != expected:
            sys.exit('Published model missing or changed: ' + str(path) + '. Restore the submission bundle.')
image_id = subprocess.check_output(['docker', 'image', 'inspect', '--format', '{{.Id}}', manifest['image']], text=True).strip()
if image_id != manifest['image_id'] and not args.allow_runtime_change:
    sys.exit('Rebuilt runtime image: use --allow-runtime-change to record it and check required versions and exact submission outputs.')
run = ROOT / 'runs' / args.run_id
run.mkdir()  # refuses any pre-existing local run
for name in ['logs', 'tables', 'evidence', 'models']:
    (run / name).mkdir()
state = {'mode': args.mode, 'run_id': args.run_id, 'scope': args.through, 'image_id': image_id,
         'runtime_image_changed': image_id != manifest['image_id'],
         'runner_sha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
         'started_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(),
         'source_sha256': manifest['source_sha256'], 'completed_stages': [],
         'script_sha256': {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((ROOT / 'scripts').glob('*.py'))},
         'spark_config_sha256': hashlib.sha256((ROOT / 'spark-defaults.conf').read_bytes()).hexdigest()}
steps = ['prepare_input', 'step2_clean_iceberg', 'step3_archetypes', 'verify_models']
if args.through != 'step3':
    steps.append('step4_undervalued')
if args.through == 'all':
    steps.extend(['step5_league_strength', 'step6_age_potential', 'step7_replacements', 'step7b_followup'])
steps.append('final_verify')
state_file = run / 'evidence/run.json'
for step in steps:
    state.update(status='running', active_stage=step)
    state_file.write_text(json.dumps(state, indent=2))
    print('Running', step, '— detailed log:', run / 'logs' / (step + '.txt'), flush=True)
    command = ['docker', 'run', '--rm', '--name', 'eve-fix-' + args.run_id,
               '--network', os.environ.get('FOOTBALL_NETWORK', 'football-recruitment_default'),
               '-e', 'SPARK_LOCAL_IP=127.0.0.1', '-e', 'EVE_RUN_ID=' + args.run_id, '-e', 'EVE_MODE=' + args.mode,
               '--mount', 'type=bind,source=' + str(ROOT) + ',target=/verify',
               '--mount', 'type=bind,source=' + str(source) + ',target=/input/source.csv,readonly',
               '--mount', 'type=bind,source=' + str(ROOT / 'spark-defaults.conf') + ',target=/opt/spark/conf/spark-defaults.conf,readonly',
               '--entrypoint', '/opt/spark/bin/spark-submit', manifest['image'], '--driver-memory', '3g',
               '/verify/scripts/' + step + '.py']
    with (run / 'logs' / (step + '.txt')).open('w') as log:
        result = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT)
    if result.returncode:
        state.update(status='failed', exit_code=result.returncode)
        state_file.write_text(json.dumps(state, indent=2))
        sys.exit('Stage failed: ' + step + '. Review its log; no original data were overwritten.')
    state['completed_stages'].append(step)
state.update(status='complete', finished_utc=datetime.datetime.now(datetime.timezone.utc).isoformat())
state_file.write_text(json.dumps(state, indent=2))
if args.mode != 'reference' and args.through == 'all':
    result = subprocess.run([sys.executable, str(ROOT / 'verify_submission.py'), args.run_id])
    state['submission_verified'] = result.returncode == 0
    if result.returncode:
        state['status'] = 'baseline_mismatch'
        state_file.write_text(json.dumps(state, indent=2))
        sys.exit('Submission comparison failed. Outputs were preserved; do not report this run as reproducing the submission.')
    state_file.write_text(json.dumps(state, indent=2))
print('Completed:', run)
