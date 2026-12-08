"""Retain diagnostic JSON separately from the mandatory full qualification batches."""
import argparse
import gzip
import hashlib
import importlib.util
import json
import sys
from pathlib import Path

sys.dont_write_bytecode = True

def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    value = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(value)
    return value

prior = module('prior', 'docs/artifacts/net-3b-lat2/retain.py')
current = module('current', 'docs/artifacts/net102c/retain.py')

def digest(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(1048576), b''):
            h.update(chunk)
    return dict(file=path.name, bytes=path.stat().st_size, sha256=h.hexdigest())

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('downloads', type=Path)
    p.add_argument('dest', type=Path)
    args = p.parse_args()
    args.dest.mkdir(parents=True, exist_ok=True)
    batches = [
        ('trace-comparison', 'focused-comparison', 48166561488),
        ('trace-baseline', 'focused-baseline', 48167216111),
        ('full-trace-comparison', 'full-profiled-comparison', 48168864457),
        ('startup-comparison', 'startup-comparison', 48169974528),
        ('startup-baseline', 'startup-baseline', 48169975950),
        ('final-ordinary', 'ordinary-evidence-head', 48168081532),
    ]
    results = {}
    for folder, batch, run in batches:
        sources = sorted((args.downloads/folder).glob('tests-*/tests.jsonl'))
        assert len(sources) == 2, (folder, len(sources))
        for src in sources:
            label = src.parent.name.split('-')[1]
            stem = batch+'-'+label
            summary = prior.retain(src, args.dest, stem)
            samples = [json.loads(l) for l in gzip.decompress((args.dest/summary['samples_file']).read_bytes()).splitlines()]
            summary['distributions'] = current.distribution(samples)
            summary['run_id'] = run
            summary['label'] = label
            summary['diagnostic_only'] = batch != 'ordinary-evidence-head'
            summary['test_passes'] = summary['test_failures'] = 0
            for line in src.read_text().splitlines():
                event = json.loads(line)
                if event.get('Test') and event['Action'] == 'pass': summary['test_passes'] += 1
                if event.get('Test') and event['Action'] == 'fail': summary['test_failures'] += 1
            summary['raw_profiles'] = [digest(f) for f in sorted(src.parent.iterdir()) if f.name != 'tests.jsonl']
            for field in ('samples_file', 'sanitized_log_file'):
                target = args.dest/summary[field]
                if target.stat().st_size > 1000000:
                    data = target.read_bytes()
                    parts = []
                    for i in range(0,len(data),1000000):
                        part = target.name+f'.part{i//1000000+1:02}'
                        (args.dest/part).write_bytes(data[i:i+1000000]); parts.append(part)
                    summary[field+'_parts'] = parts
                    target.unlink()
            (args.dest/(stem+'.summary.json')).write_text(json.dumps(summary, indent=2)+'\n')
            results[stem] = summary
    (args.dest/'summary.json').write_text(json.dumps(results, indent=2)+'\n')
    print(json.dumps({k:dict(distributions=v['distributions'],passes=v['test_passes'],failures=v['test_failures']) for k,v in results.items()},indent=2))

if __name__ == '__main__': main()
