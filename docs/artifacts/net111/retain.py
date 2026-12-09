#!/usr/bin/env python3
"""Retain an entire downloaded startup or recovery batch, never select or exclude attempts.

Usage: python3 docs/artifacts/net111/retain.py DOWNLOAD OUTPUT RUN_ID EXPECTED
Extract OUTPUT/*.tar.gz to reproduce with hack/startup-qualification.py summarize.
Trace binaries stay in the original Actions artifacts; the manifest hashes each.
"""
import gzip
import hashlib
import io
import json
from pathlib import Path
import re
import sys
import tarfile

source, target, run_id, expected = sys.argv[1:]
source, target = Path(source), Path(target)
target.mkdir(parents=True, exist_ok=True)
manifest = {'run_id': run_id, 'expected_per_source': int(expected), 'shards': []}
all_rows = []


def digest(data):
    return hashlib.sha256(data).hexdigest()


def sanitize(data):
    text = data.decode()
    for prefix in ('/Users/', '/root/', '/home/runner/', '/tmp/', '/var/folders/'):
        text = re.sub(re.escape(prefix) + r'[^\s"\\]*', '<local-path>', text)
    return text.encode()


record_paths = sorted(source.rglob('attempts.jsonl')) + sorted(source.rglob('records.jsonl'))
recovery = bool(list(source.rglob('records.jsonl')))
for records_path in record_paths:
    root = records_path.parent
    metadata = json.loads((root / 'metadata.json').read_text())
    rows = [json.loads(line) for line in records_path.read_text().splitlines()]
    shard = {'metadata': metadata, 'files': []}
    archive_data = io.BytesIO()
    with gzip.GzipFile(fileobj=archive_data, mode='wb', mtime=0) as compressed, tarfile.open(fileobj=compressed, mode='w') as archive:
        names = ['metadata.json', records_path.name] + [r['log'] for r in rows]
        for name in names:
            raw = (root / name).read_bytes()
            content = gzip.decompress(raw) if name.endswith('.gz') else raw
            clean = sanitize(content)
            retained = gzip.compress(clean, mtime=0) if name.endswith('.gz') else clean
            info = tarfile.TarInfo(f'shard-{metadata["shard"]:02d}/' + name)
            info.size = len(retained)
            archive.addfile(info, io.BytesIO(retained))
            shard['files'].append({'name': name, 'bytes': len(raw), 'sha256': digest(raw),
                                   'content_sha256': digest(content), 'retained_sha256': digest(retained)})
        for trace in sorted(root.glob('*.trace')):
            raw = trace.read_bytes()
            shard['files'].append({'name': trace.name, 'bytes': len(raw), 'sha256': digest(raw),
                                   'location': 'original Actions artifact (90 days)' if run_id.isdecimal() else 'local diagnostic trace; no timing qualification'})
    name = f'shard-{metadata["shard"]:02d}.tar.gz'
    payload = archive_data.getvalue()
    # Respect the repository's small-evidence file limit without losing content.
    parts = []
    for index, offset in enumerate(range(0, len(payload), 900_000)):
        part_name = name if len(payload) <= 900_000 else name + f'.part{index:02d}'
        data = payload[offset:offset + 900_000]
        (target / part_name).write_bytes(data)
        parts.append({'name': part_name, 'bytes': len(data), 'sha256': digest(data)})
    shard['archive'] = {'name': name, 'bytes': len(payload), 'sha256': digest(payload), 'parts': parts}
    manifest['shards'].append(shard)
    all_rows.extend(rows)

if recovery:
    keys = [(r['shard'], r['attempt']) for r in all_rows]
    assert len(all_rows) == int(expected), 'incomplete recovery batch'
else:
    keys = [(r['shard'], r['pair'], r['source']) for r in all_rows]
    for label in ('main', 'pr'):
        assert sum(r['source'] == label for r in all_rows) == int(expected), 'incomplete batch'
assert len(keys) == len(set(keys)), 'duplicate attempts'
manifest['integrity_errors'] = sum(bool(r['integrity_error']) for r in all_rows)
for row in all_rows:
    assert row['raw_sha256'] == next(f['content_sha256'] for s in manifest['shards']
        if s['metadata']['shard'] == row['shard'] for f in s['files'] if f['name'] == row['log']), 'log hash mismatch'
for shard in manifest['shards']:
    name = f'shard-{shard["metadata"]["shard"]:02d}.manifest.json'
    data = (json.dumps(shard, indent=2) + '\n').encode()
    (target / name).write_bytes(data)
    shard['files'] = {'manifest': name, 'bytes': len(data), 'sha256': digest(data)}
(target / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
print(f'retained {len(all_rows)} original attempts in {len(manifest["shards"])} shards')
