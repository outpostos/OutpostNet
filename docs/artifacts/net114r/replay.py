#!/usr/bin/env python3
"""Verify retained hashes and replay every NET-114R qualification sample."""
import argparse
import gzip
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import sys
import tarfile

sys.dont_write_bytecode = True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('scratch', type=Path)
    args = parser.parse_args()
    evidence = Path(__file__).resolve().parent
    repo = evidence.parents[2]
    manifest = json.loads((evidence / 'manifest.json').read_text())
    for name, row in manifest['files'].items():
        data = (evidence / name).read_bytes()
        assert len(data) == row['bytes'], name
        assert hashlib.sha256(data).hexdigest() == row['sha256'], name
    download = args.scratch / 'download'

    def unpack(row, target):
        target.parent.mkdir(parents=True, exist_ok=True)
        packed = b''.join((evidence / name).read_bytes() for name in row['files'])
        assert hashlib.sha256(packed).hexdigest() == row['gzip_sha256']
        data = gzip.decompress(packed)
        assert hashlib.sha256(data).hexdigest() == row['sanitized_sha256']
        target.write_bytes(data)

    for mode in ['http', 'agent']:
        for attempt in range(1, 11):
            row = json.loads((evidence / f'{mode}-{attempt:02}.summary.json').read_text())
            unpack(row['retained'], download / 'agent-ten' /
                   f'tests-{mode}-{attempt}-48215829198-1' / 'tests.jsonl')
    for mode in ['normal', 'contended']:
        row = json.loads((evidence / f'stress-{mode}.summary.json').read_text())
        target = download / 'share-stress' / f'share-stress-{mode}-48215843511-1'
        unpack(row['retained'], target / 'stress.jsonl')
        unpack(row['runner'], target / 'runner.txt')

    startup = args.scratch / 'startup'
    startup.mkdir(parents=True, exist_ok=True)
    source = evidence / 'startup-resident'
    retained = json.loads((source / 'manifest.json').read_text())
    for shard in retained['shards']:
        row = shard['archive']
        data = b''.join((source / part['name']).read_bytes() for part in row['parts'])
        assert hashlib.sha256(data).hexdigest() == row['sha256']
        with tarfile.open(fileobj=io.BytesIO(data), mode='r:gz') as archive:
            archive.extractall(startup, filter='data')
        members = json.loads((source / shard['files']['manifest']).read_text())
        for member in members['files']:
            path = startup / f'shard-{shard["metadata"]["shard"]:02}' / member['name']
            assert hashlib.sha256(path.read_bytes()).hexdigest() == member['retained_sha256']

    spec = importlib.util.spec_from_file_location('qualify', evidence / 'qualify.py')
    qualify = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(qualify)
    summary = qualify.summarize(download, evidence, args.scratch / 'replayed')
    assert summary == json.loads((evidence / 'summary.json').read_text())
    startup_summary = json.loads(subprocess.check_output([
        sys.executable, str(repo / 'hack/startup-qualification.py'), 'summarize',
        str(startup), '--expected', '2000']))
    assert startup_summary == json.loads((evidence / 'startup-summary.json').read_text())
    combined = startup_summary['pr']
    assert combined['attempts'] == combined['first_p0_samples'] == 2000
    assert not any(combined[key] for key in [
        'test_failures', 'integrity_errors', 'response_errors',
        'latency_failures', 'recovery_failures'])
    assert summary['all_passed']
    print(json.dumps({'manifest_files_verified': len(manifest['files']),
                      'full_jobs_passed': summary['full_jobs_passed'],
                      'stress_executions': summary['stress_executions'],
                      'startup_combined_attempts': combined['attempts'],
                      'all_distributions_match': True}, indent=2))


if __name__ == '__main__':
    main()
