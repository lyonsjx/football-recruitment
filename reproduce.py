#!/usr/bin/env python3
"""Run the marker's end-to-end check; preserve every result, including failures."""
import argparse
import csv
import datetime
import hashlib
import html
import importlib.metadata
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import uuid

ROOT=Path(__file__).resolve().parent
EVE=ROOT/'reproduction/eve'


def load(path): return json.loads(path.read_text())
def digest(path): return hashlib.sha256(path.read_bytes()).hexdigest()
def message(text): print(text,flush=True)
def execute(command): subprocess.run([str(x) for x in command],cwd=ROOT,check=True)


def preflight(source, allow_runtime_change):
    expected=load(EVE/'manifest.json')
    if not source.is_file() or digest(source)!=expected['source_sha256']:
        raise RuntimeError('Source CSV missing or changed. Place the reviewed CSV in data/raw/new-players-data-full.csv.')
    versions={}
    for requirement in (EVE/'reporting/requirements.txt').read_text().splitlines():
        package,wanted=requirement.split('==');actual=importlib.metadata.version(package)
        if actual!=wanted: raise RuntimeError(f'{package}: expected {wanted}, found {actual}. Install reporting/requirements.txt in the project virtual environment.')
        versions[package]=actual
    image=subprocess.check_output(['docker','image','inspect','--format','{{.Id}}',expected['image']],text=True).strip()
    if image!=expected['image_id'] and not allow_runtime_change:
        raise RuntimeError('Runtime image differs. After reviewing a rebuilt runtime, use --allow-runtime-change; output checks still apply.')
    network=os.environ.get('FOOTBALL_NETWORK','football-recruitment_default')
    subprocess.run(['docker','network','inspect',network],stdout=subprocess.DEVNULL,check=True)
    active=[json.loads(line) for line in subprocess.check_output(['docker','ps','--filter','network='+network,'--format','json'],text=True).splitlines() if line.strip()]
    if any(item['Names'].startswith(('eve-fix-','eve-report-')) for item in active):
        raise RuntimeError('Another recruitment job is active. Wait for it to finish before starting this check.')
    for service in ['namenode','datanode']:
        if not any(service in item['Names'] and '(healthy)' in item['Status'] for item in active):
            raise RuntimeError('HDFS is not healthy. Start it with: bash infra/stack.sh up -d --wait --wait-timeout 180 namenode datanode')
    baseline=load(EVE/'submission/baseline.json')
    for rel,sha in baseline['model_sha256'].items():
        if not (EVE/'submission'/rel).is_file() or digest(EVE/'submission'/rel)!=sha:
            raise RuntimeError('Published model missing or changed: '+rel)
    for rel,sha in expected['reference_sha256'].items():
        if not (EVE/rel).is_file() or digest(EVE/rel)!=sha:
            raise RuntimeError('Historical comparison file missing or changed: '+rel)
    for required in ['reports/final/analysis_summary.json','reproduction/eve/runs/report_reference/tables/step4_valuation.csv','reproduction/eve/runs/report_training/tables/report_column_audit.csv']:
        if not (ROOT/required).is_file(): raise RuntimeError('Incomplete submission download: '+required)
    return {'source_sha256':digest(source),'image_id':image,'network':network,'report_packages':versions,
            'python':sys.version,'platform':sys.platform,'checker_sha256':digest(Path(__file__)),'analysis':'Actual Spark, HDFS, Iceberg and GraphFrames; Spark local[2]'}


def compare_metrics(actual,expected,path=''):
    differences=[]
    ignored={'primary_run','training_run','reference_run'}
    if isinstance(actual,dict) and isinstance(expected,dict):
        for key in sorted((set(actual)|set(expected))-ignored):
            if key not in actual or key not in expected:differences.append(path+'/'+key+': missing key')
            else:differences.extend(compare_metrics(actual[key],expected[key],path+'/'+key))
    elif isinstance(actual,list) and isinstance(expected,list):
        if len(actual)!=len(expected):differences.append(path+': list length differs')
        else:
            for i,(a,b) in enumerate(zip(actual,expected)):differences.extend(compare_metrics(a,b,path+'/'+str(i)))
    elif actual!=expected:differences.append(f'{path}: expected {expected!r}; actual {actual!r}')
    return differences


def verify_report_artifacts(output):
    from zipfile import ZipFile
    from lxml import etree
    manifest=load(output/'figure_manifest.json')
    assert len(manifest['figures'])==25
    for figure in manifest['figures']:
        for kind in ['png','pdf','svg']:assert (output/figure[kind]).is_file()
    with ZipFile(output/'DS8003_Football_Recruitment_Report.docx') as z:
        assert z.testzip() is None
        ns={'w':'http://schemas.openxmlformats.org/wordprocessingml/2006/main'}
        body=etree.fromstring(z.read('word/document.xml'));notes=etree.fromstring(z.read('word/footnotes.xml'))
        assert body.xpath('//w:footnoteReference/@w:id',namespaces=ns)==['1','2','3','4','5']
        assert notes.xpath('//w:footnote[not(@w:type)]/@w:id',namespaces=ns)==['1','2','3','4','5']
        assert b'[[FN' not in z.read('word/document.xml')
    return {'figures':25,'formats':['png','pdf','svg'],'native_footnotes':5,
            'layout':'DOCX rebuilt; pagination must be checked after export in Word/LibreOffice. PDF generation is not part of numerical verification.'}


def write_summary(folder, result):
    status=result['status'].upper()
    details=[]
    for mode,run in result.get('runs',{}).items():
        details.append(f"{mode}: {run['tables_checked']} tables; {run['flags']} flagged; exact player IDs match: {run['exact_flagged_ids_match']}")
    if result.get('report_checks'):
        details.append('Additional report tables: '+str(sum(x['matches'] for x in result['report_checks']))+'/'+str(len(result['report_checks'])))
    if 'metric_differences' in result:details.append('Report metric differences: '+str(len(result['metric_differences'])))
    if result.get('error'):details.append('Stopped because: '+result['error'])
    details+=result.get('limitations',[])
    listing=''.join('<li>'+html.escape(line)+'</li>' for line in details)
    links='<p><a href="check_result.json">Full verification evidence</a></p>'
    if (folder/'report/figure_gallery.html').exists():links+='<p><a href="report/figure_gallery.html">View current analysis figures</a></p>'
    if (folder/'report/supporting_notes.html').exists():links+='<p><a href="report/supporting_notes.html">Historical comparison figures and notes</a></p>'
    if (folder/'report/DS8003_Football_Recruitment_Report.docx').exists():links+='<p><a href="report/DS8003_Football_Recruitment_Report.docx">Open regenerated Word report</a></p>'
    (folder/'CHECK.html').write_text('<!doctype html><meta charset="utf-8"><title>Football marking check</title><style>body{font:18px/1.6 system-ui;max-width:850px;margin:50px auto;padding:0 24px}h1{color:'+('#176b45' if status=='PASS' else '#a52a2a')+'}li{margin:12px 0}</style><h1>'+status+' — Football marking check</h1><p>'+html.escape(result['prefix'])+'</p><ul>'+listing+'</ul>'+links)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source',type=Path,default=ROOT/'data/raw/new-players-data-full.csv')
    parser.add_argument('--check-only',action='store_true')
    parser.add_argument('--allow-runtime-change',action='store_true')
    parser.add_argument('--resume-prefix',help='Explicitly verify/reuse already completed runs with this prefix, then finish later stages')
    args=parser.parse_args()
    prefix=args.resume_prefix or 'marker_'+datetime.datetime.now().strftime('%Y%m%d_%H%M%S')+'_'+uuid.uuid4().hex[:4]
    if not re.fullmatch(r'[a-z][a-z0-9_]{0,50}',prefix):parser.error('Run prefix must be lowercase letters, digits or underscores, at most 51 characters')
    checks=ROOT/'checks'/prefix
    if checks.exists():raise RuntimeError('Check output already exists; preserved. Run again without --resume-prefix for a completely new check.')
    message('Checking source, tools, published models and comparison inputs...')
    env=preflight(args.source.resolve(),args.allow_runtime_change)
    message('Preflight passed. No Codex installation or previous HDFS analysis results are needed.')
    if args.check_only:return
    checks.mkdir(parents=True)
    result={'status':'running','prefix':prefix,'environment':env,'runs':{},'report_checks':[],
            'scope':'Fresh training and published-model reproduction from raw CSV, exact result checks, report statistics, all 25 figures and editable Word report. Historical comparison inputs are explicitly retained.'}
    result_file=checks/'check_result.json'
    result_file.write_text(json.dumps(result,indent=2)+'\n')
    try:
        for suffix,mode in [('train','train'),('replay','reproduce')]:
            run_id=prefix+'_'+suffix;run=EVE/'runs'/run_id
            message('\n'+('1/5 Fresh training' if mode=='train' else '2/5 Published-model reproduction')+': '+run_id)
            if args.resume_prefix and run.exists():
                state=load(run/'evidence/run.json')
                if state['status']!='complete' or state['mode']!=mode:raise RuntimeError('Cannot reuse incomplete or wrong-mode run: '+run_id)
                if state['source_sha256']!=env['source_sha256'] or state['image_id']!=env['image_id']:raise RuntimeError('Completed run input/runtime differs')
                for name,sha in state['script_sha256'].items():
                    if digest(EVE/'scripts'/name)!=sha:raise RuntimeError('Completed run used different code: '+name)
                message('Explicit reuse requested; rechecking all 36 tables and exact flagged IDs.')
                execute([sys.executable,EVE/'verify_submission.py',run_id])
            else:
                command=[sys.executable,EVE/'run.py',args.source.resolve(),'--run-id',run_id,'--mode',mode]
                if args.allow_runtime_change:command.append('--allow-runtime-change')
                execute(command)
            result['runs'][mode]=load(run/'evidence/submission_check.json')
            result_file.write_text(json.dumps(result,indent=2)+'\n')
        run_id=prefix+'_train';run=EVE/'runs'/run_id
        message('\n3/5 Recomputing additional report statistics in Spark...')
        if not (run/'evidence/report_statistics.json').exists():execute([sys.executable,EVE/'reporting/export_report_evidence.py','--run-id',run_id])
        spec=importlib.util.spec_from_file_location('submission_verifier',EVE/'verify_submission.py')
        verifier=importlib.util.module_from_spec(spec);spec.loader.exec_module(verifier)
        for filename in ['report_column_audit.csv','report_regression_predictions.csv','report_age_effects.csv','report_graph_degrees.csv']:
            actual=verifier.table_signature(run/'tables'/filename)
            expected=verifier.table_signature(EVE/'runs/report_training/tables'/filename)
            result['report_checks'].append({'table':filename,'actual':actual,'expected':expected,'matches':actual==expected})
        if not all(c['matches'] for c in result['report_checks']):
            raise RuntimeError('Additional report tables differ: '+', '.join(c['table'] for c in result['report_checks'] if not c['matches']))
        message('\n4/5 Regenerating all 25 figures from your new training run...')
        output=checks/'report'
        execute([sys.executable,EVE/'reporting/generate_figures.py','--primary-run',run_id,'--training-run',run_id,'--reference-run','report_reference','--output',output])
        differences=compare_metrics(load(output/'analysis_summary.json'),load(ROOT/'reports/final/analysis_summary.json'))
        result['metric_differences']=differences
        if differences:raise RuntimeError('Report metrics differ; see check_result.json')
        message('\n5/5 Rebuilding the editable Word report...')
        execute([sys.executable,EVE/'reporting/build_report.py','--output',output,'--team',EVE/'reporting/team.json'])
        result['artifacts']=verify_report_artifacts(output)
        result['status']='pass'
        result['limitations']=['Uses the existing pinned Docker image and healthy HDFS services; this is not an independent image-build or different-hardware test.','Figure styling and Word/PDF bytes are not numerical results. All analytical comparisons are exact; image-byte identity and Word pagination are not asserted.']
        message('\nPASS: both full runs match all 36 baseline tables and the exact 728 flagged IDs.')
        message('PASS: four additional report tables and every report metric match exactly.')
        message('Regenerated: 25 figures and the editable Word report. Check: '+str(checks))
        message('Open the gallery: '+str(output/'figure_gallery.html'))
    except BaseException as exc:
        result['status']='failed';result['error']=str(exc)
        message('\nFAILED: '+str(exc)+'\nOutputs are preserved at '+str(checks))
        raise
    finally:
        result_file.write_text(json.dumps(result,indent=2)+'\n')
        write_summary(checks,result)
        message('Check summary: '+str(checks/'CHECK.html'))

if __name__=='__main__':
    try:main()
    except KeyboardInterrupt:
        message('Check interrupted; outputs preserved.');sys.exit(130)
    except Exception as exc:
        message('Check stopped: '+str(exc));sys.exit(1)
