"""Export extra report statistics through the existing verified Spark image."""
import argparse, fcntl, json, os, subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
p = argparse.ArgumentParser(); p.add_argument('--run-id', required=True); args = p.parse_args()
run = ROOT / 'runs' / args.run_id
state = json.loads((run / 'evidence/run.json').read_text())
assert state['status'] == 'complete' and state['scope'] == 'all'
lock = (ROOT / '.runner.lock').open('a')
fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
manifest = json.loads((ROOT / 'manifest.json').read_text())
image = subprocess.check_output(['docker','image','inspect','--format','{{.Id}}',manifest['image']],text=True).strip()
assert image == state['image_id'], 'Runtime differs from the completed run; report statistics must use the same image'
if (run / 'evidence/report_statistics.json').exists():
    raise SystemExit('Report evidence already exists; preserved')
command = ['docker','run','--rm','--name','eve-report-statistics','--network',
           os.environ.get('FOOTBALL_NETWORK','football-recruitment_default'),'-e','SPARK_LOCAL_IP=127.0.0.1',
           '-e','EVE_RUN_ID=' + args.run_id,'-e','EVE_MODE=' + state['mode'],
           '--mount','type=bind,source=' + str(ROOT) + ',target=/verify',
           '--mount','type=bind,source=' + str(ROOT / 'spark-defaults.conf') + ',target=/opt/spark/conf/spark-defaults.conf,readonly',
           '--entrypoint','/opt/spark/bin/spark-submit',manifest['image'],'--driver-memory','3g',
           '/verify/reporting/spark_report_audit.py']
with (run / 'logs/report_statistics.txt').open('w') as log:
    subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=True)
print('Completed report statistics:', run)
