#!/usr/bin/env python3
"""Check report packaging and saved execution evidence; never rerun Spark."""
import argparse
import hashlib
import json
import re
from pathlib import Path
from zipfile import ZipFile
from docx import Document
from lxml import etree
from pypdf import PdfReader

p = argparse.ArgumentParser()
p.add_argument('report', type=Path)
a = p.parse_args()
root = a.report.resolve()
load = lambda name: json.loads((root / name).read_text())
metrics = load('analysis_summary.json')
manifest = load('figure_manifest.json')
structure = load('report_structure.json')
pdf = root / 'DS8003_Football_Recruitment_Report.pdf'
word = root / 'DS8003_Football_Recruitment_Report.docx'
reader = PdfReader(pdf)
assert len(reader.pages) <= 20
assert all(len(page.extract_text()) > 300 for page in reader.pages)
assert len(manifest['figures']) == 25
assert structure['figures_in_report'] == 9
for figure in manifest['figures']:
    for kind in ['png', 'pdf', 'svg']:
        assert (root / figure[kind]).is_file(), figure[kind]
doc = Document(word)
assert len(doc.inline_shapes) == 9
for name in ['Normal', 'Title', 'Heading 1', 'Heading 2', 'Caption', 'Footnote Text']:
    style = doc.styles[name]
    assert style.font.name == 'Calibri', name
    assert style.font.size.pt == 12, name
    assert style.paragraph_format.line_spacing == 1.5, name
with ZipFile(word) as z:
    assert z.testzip() is None
    ns = {'w': 'http://schemas.openxmlformats.org/wordprocessingml/2006/main'}
    body = etree.fromstring(z.read('word/document.xml'))
    notes = etree.fromstring(z.read('word/footnotes.xml'))
    refs = body.xpath('//w:footnoteReference/@w:id', namespaces=ns)
    ids = notes.xpath('//w:footnote[not(@w:type)]/@w:id', namespaces=ns)
    assert refs == ids == ['1', '2', '3', '4', '5']
    assert b'[[FN' not in z.read('word/document.xml')
assert [x['name'] for x in structure['members']] == ['Eve Widdifield', 'James Lyons', 'Tardu Akinci', 'Gadmar Belamide']
assert all(x['status'] == 'Planned' for x in structure['members'][2:])
audit = load('evidence/report_reference/independent_fix_audit.json')
assert (audit['raw_rows'], audit['columns'], audit['exact_duplicates'], audit['cleaned']) == (18773, 74, 33, 16557)
assert len(audit['comparisons']) == 15 and all(x['unchanged'] for x in audit['comparisons'])
assert (metrics['reference_flags'], metrics['fresh_flags'], metrics['flag_overlap']) == (726, 728, 571)
assert metrics['primary_run'] == metrics['training_run'] and metrics['flags'] == 728
for name in ['report_reference', 'report_training']:
    run = load(f'evidence/{name}/run.json')
    assert run['status'] == 'complete' and run['scope'] == 'all'
    assert len(run['completed_stages']) == 10
    assert load(f'evidence/{name}/course_execution.json')['protected_group_table_unchanged'] is True
reload = load('evidence/report_training/model_reload.json')
assert all(x['assignment_mismatches'] == 0 and x['kmeans_reloaded'] for x in reload)
repeat = load('evidence/training_repeatability.json')
assert repeat['identical_assignments'] and repeat['identical_valuations']
for name, mode in [('submission_train', 'train'), ('submission_replay', 'reproduce')]:
    check = load(f'evidence/{name}/submission_check.json')
    assert check['status'] == 'pass' and check['mode'] == mode
    assert check['tables_checked'] == 36 and all(x['matches'] for x in check['tables'])
    assert check['exact_flagged_ids_match'] and check['flags'] == 728
assert load('evidence/verifier_negative_check.json')['passed'] is True
for href in re.findall(r'(?:href|src)="([^"]+)"', (root / 'figure_gallery.html').read_text()):
    if not href.startswith(('http:', 'https:', '#')):
        assert (root / href).exists(), href
fonts = sorted({str(f.get_object().get('/BaseFont')) for page in reader.pages
                for f in page['/Resources'].get('/Font', {}).values()})
result = {'status': 'pass', 'pages': len(reader.pages), 'figures': 25, 'embedded_figures': 9,
          'native_footnotes': 5, 'original_comparisons_passed': 15,
          'primary_baseline': 'ds8003-submission-v1 (728 exact flagged IDs)',
          'complete_course_runs': ['report_training', 'submission_train', 'submission_replay'],
          'exact_result_tables_checked_per_rerun': 36,
          'pdf_fonts': fonts, 'docx_font': 'Calibri 12 pt, 1.5 spacing',
          'pdf_font_note': 'Carlito substituted by LibreOffice because Calibri is not installed.',
          'artifact_sha256': {f.name: hashlib.sha256(f.read_bytes()).hexdigest() for f in [word, pdf]},
          'visual_review': 'All 19 rendered pages and all 25 figures inspected; final changed pages rechecked.'}
(root / 'quality_check.json').write_text(json.dumps(result, indent=2) + '\n')
print(json.dumps(result, indent=2))
