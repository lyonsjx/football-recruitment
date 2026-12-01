"""Insert this report's native Word footnotes without an external application."""
from zipfile import ZipFile, ZIP_DEFLATED
from lxml import etree as E

W='http://schemas.openxmlformats.org/wordprocessingml/2006/main'
R='http://schemas.openxmlformats.org/officeDocument/2006/relationships'
P='http://schemas.openxmlformats.org/package/2006/relationships'
C='http://schemas.openxmlformats.org/package/2006/content-types'
XML='http://www.w3.org/XML/1998/namespace'


def element(name, **attrs):
    node=E.Element('{'+W+'}'+name)
    for key,value in attrs.items(): node.set('{'+W+'}'+key,str(value))
    return node


def text_run(parent, text):
    run=E.SubElement(parent,'{'+W+'}r'); node=E.SubElement(run,'{'+W+'}t')
    node.set('{'+XML+'}space','preserve'); node.text=text
    return run


def add_footnotes(path, entries):
    with ZipFile(path) as z: parts={name:z.read(name) for name in z.namelist()}
    assert 'word/footnotes.xml' not in parts, 'Refusing to replace existing notes'
    body=E.fromstring(parts['word/document.xml'])
    notes=E.Element('{'+W+'}footnotes',nsmap={'w':W,'r':R})
    links=E.Element('{'+P+'}Relationships',nsmap={None:P})
    for ident,kind in [(-1,'separator'),(0,'continuationSeparator')]:
        note=element('footnote',id=ident,type=kind); notes.append(note)
        para=element('p'); run=element('r');run.append(element(kind));para.append(run);note.append(para)
    for ident,entry in enumerate(entries,1):
        matches=body.xpath('//w:t[text()=$marker]',namespaces={'w':W},marker=entry['marker'])
        assert len(matches)==1, entry['marker']
        run=matches[0].getparent();run.remove(matches[0])
        props=element('rPr');props.append(element('vertAlign',val='superscript'));run.insert(0,props)
        run.append(element('footnoteReference',id=ident))
        note=element('footnote',id=ident);notes.append(note);para=element('p');note.append(para)
        props=element('pPr');props.append(element('pStyle',val='FootnoteText'));para.append(props)
        run=element('r');props=element('rPr');props.append(element('vertAlign',val='superscript'))
        run.append(props);run.append(element('footnoteRef'));para.append(run);text_run(para,' ')
        if entry.get('url'):
            label=entry['link_text'];assert entry['text'].count(label)==1
            before,after=entry['text'].split(label)
            if before:text_run(para,before)
            rid='rId'+str(ident)
            link=E.SubElement(para,'{'+W+'}hyperlink',{'{'+R+'}id':rid})
            linked=text_run(link,label);props=element('rPr')
            props.append(element('color',val='0563C1'));props.append(element('u',val='single'));linked.insert(0,props)
            E.SubElement(links,'{'+P+'}Relationship',Id=rid,Type=R+'/hyperlink',Target=entry['url'],TargetMode='External')
            if after:text_run(para,after)
        else:text_run(para,entry['text'])
    rels=E.fromstring(parts['word/_rels/document.xml.rels'])
    used={node.get('Id') for node in rels};num=1
    while 'rId'+str(num) in used:num+=1
    E.SubElement(rels,'{'+P+'}Relationship',Id='rId'+str(num),Type=R+'/footnotes',Target='footnotes.xml')
    types=E.fromstring(parts['[Content_Types].xml'])
    E.SubElement(types,'{'+C+'}Override',PartName='/word/footnotes.xml',ContentType='application/vnd.openxmlformats-officedocument.wordprocessingml.footnotes+xml')
    for name,node in [('word/document.xml',body),('word/footnotes.xml',notes),('word/_rels/footnotes.xml.rels',links),('word/_rels/document.xml.rels',rels),('[Content_Types].xml',types)]:
        parts[name]=E.tostring(node,xml_declaration=True,encoding='UTF-8',standalone=True)
    staged=path.with_suffix('.staged.docx')
    with ZipFile(staged,'w',ZIP_DEFLATED) as z:
        for name,content in parts.items():z.writestr(name,content)
    staged.replace(path)
