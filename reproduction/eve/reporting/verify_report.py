#!/usr/bin/env python3
"""Check report files and saved validation evidence; never rerun Spark."""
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
validation = load('report_validation.json')
pdf = root / 'DS8003_Football_Recruitment_Report.pdf'
word = root / 'DS8003_Football_Recruitment_Report.docx'
reader = PdfReader(pdf)
assert 1 <= len(reader.pages) <= 20
assert all(len(page.extract_text() or '') > 300 for page in reader.pages)
assert len(manifest['figures']) == 25
assert structure['figures_in_report'] == 8
assert sum(bool(x['main_report']) for x in manifest['figures']) == 8
for figure in manifest['figures']:
    for kind in ['png', 'pdf', 'svg']:
        assert (root / figure[kind]).is_file(), figure[kind]
doc = Document(word)
assert len(doc.inline_shapes) == 8
with ZipFile(word) as z:
    assert z.testzip() is None
    ns = {'w': 'http://schemas.openxmlformats.org/wordprocessingml/2006/main'}
    body = etree.fromstring(z.read('word/document.xml'))
    notes = etree.fromstring(z.read('word/footnotes.xml'))
    refs = body.xpath('//w:footnoteReference/@w:id', namespaces=ns)
    ids = notes.xpath('//w:footnote[not(@w:type)]/@w:id', namespaces=ns)
    assert len(refs) == 5 and len(set(refs)) == 5 and set(refs) == set(ids)
    assert b'[[FN' not in z.read('word/document.xml')
    text = ' '.join(body.xpath('//w:t/text()', namespaces=ns))
    for removed in ['726', 'supplied assignments', 'missing fitted', 'original-output comparisons', 'original-model recovery']:
        assert removed not in text, removed
    styles = etree.fromstring(z.read('word/styles.xml'))
    normal = doc.styles['Normal']
    defaults = styles.find('w:docDefaults', ns)
    def default_attr(path, attribute):
        node = defaults.find(path, ns) if defaults is not None else None
        return node.get('{'+ns['w']+'}'+attribute) if node is not None else None
    font = normal.font.name or default_attr('w:rPrDefault/w:rPr/w:rFonts', 'ascii')
    size = normal.font.size.pt if normal.font.size else float(default_attr('w:rPrDefault/w:rPr/w:sz', 'val'))/2
    spacing = normal.paragraph_format.line_spacing or float(default_attr('w:pPrDefault/w:pPr/w:spacing', 'line'))/240
    assert (font, size, spacing) == ('Calibri', 12, 1.5), (font, size, spacing)
assert [x['name'] for x in structure['members']] == ['Eve Widdifield', 'James Lyons', 'Tardu Akinci', 'Gadmar Belamide']
assert metrics['primary_run'] == metrics['training_run'] == validation['run_id']
assert (metrics['flags'], metrics['eligible'], metrics['cleaned']) == (728, 16229, 16557)
assert validation['status'] == 'pass' and validation['source_matches']
assert validation['tables_checked'] == 36 and all(x['matches'] and x['actual'] == x['expected'] for x in validation['tables'])
assert validation['flags'] == 728 and validation['exact_flagged_ids_match']
assert validation['flagged_ids_sha256'] == validation['expected_flagged_ids_sha256']
assert validation['model_assignment_rows'] == 16557 and validation['model_assignment_mismatches'] == 0
run_id = metrics['primary_run']
course = load(f'evidence/{run_id}/course_execution.json')
reloads = load(f'evidence/{run_id}/model_reload.json')
assert course['mode'] in ('train', 'reproduce')
assert course['valuation_counts'] == {'players': 16557, 'eligible': 16229, 'undervalued': 728}
assert len(course['tables']) == validation['iceberg_tables']
assert all(x['assignment_mismatches'] == 0 and x['kmeans_reloaded'] and x['scaler_reloaded'] for x in reloads)
for name in ['figure_gallery.html', 'supporting_notes.html']:
    for href in re.findall(r'(?:href|src)="([^"]+)"', (root / name).read_text()):
        if not href.startswith(('http:', 'https:', '#')):
            assert (root / href).exists(), href
fonts = sorted({str(f.get_object().get('/BaseFont')) for page in reader.pages
                for f in page['/Resources'].get('/Font', {}).values()})
result = {'status': 'pass', 'pages': len(reader.pages), 'figures': 25, 'embedded_figures': 8,
          'native_footnotes': 5, 'primary_run': run_id,
          'exact_result_tables_matching': 36, 'exact_flagged_players_matching': 728,
          'pdf_fonts': fonts, 'docx_body': 'Calibri 12 pt, 1.5 spacing',
          'artifact_sha256': {f.name: hashlib.sha256(f.read_bytes()).hexdigest() for f in [word, pdf]},
          'visual_review': 'Required separately; automated structural checks do not establish layout quality.'}
(root / 'quality_check.json').write_text(json.dumps(result, indent=2) + '\n')
print(json.dumps(result, indent=2))
