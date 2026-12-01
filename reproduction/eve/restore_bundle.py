#!/usr/bin/env python3
"""Restore hash-verified local inputs/results without overwriting tracked code."""
import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import zipfile

ROOT = Path(__file__).resolve().parent


def restore_bundle(bundle: Path, destination: Path = ROOT):
    expected = json.loads((ROOT / 'release_assets.json').read_text())['assets']['football-project-fixes.zip']['sha256']
    if hashlib.sha256(bundle.read_bytes()).hexdigest() != expected:
        raise ValueError('Bundle SHA-256 differs from the verified release')
    destination = destination.resolve()
    pending = []
    skipped = 0
    prefix = 'football-project-fixes/'
    with zipfile.ZipFile(bundle) as archive:
        hashes = json.loads(archive.read(prefix + 'package_files.json'))
        for info in archive.infolist():
            if info.is_dir() or not info.filename.startswith(prefix):
                continue
            relative = PurePosixPath(info.filename[len(prefix):])
            if relative.parts[0] not in ('reference', 'runs'):
                continue
            if relative.is_absolute() or '..' in relative.parts or '\\' in str(relative):
                raise ValueError('Unsafe bundle path')
            target = destination.joinpath(*relative.parts)
            if not target.resolve().is_relative_to(destination):
                raise ValueError('Destination escapes the restore directory')
            content = archive.read(info)
            file_hash = hashlib.sha256(content).hexdigest()
            if file_hash != hashes.get(str(relative)):
                raise ValueError('File hash mismatch: ' + str(relative))
            if target.exists():
                if not target.is_file() or hashlib.sha256(target.read_bytes()).hexdigest() != file_hash:
                    raise FileExistsError('Conflicting local file; preserved: ' + str(target))
                skipped += 1
            else:
                pending.append((target, content))
    # Complete validation before writing; each new file is created exclusively.
    for target, content in pending:
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open('xb') as output:
            output.write(content)
    return {'restored_files': len(pending), 'identical_files_skipped': skipped,
            'tracked_code_untouched': True, 'destination': str(destination)}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('bundle', type=Path)
    args = parser.parse_args()
    print(json.dumps(restore_bundle(args.bundle), indent=2))
