"""Retain every fixed-batch artifact and summarize all P0/small-P1 samples."""
import argparse
import gzip
import importlib.util
import json
import math
import re
import sys
from collections import defaultdict
from pathlib import Path

sys.dont_write_bytecode = True


def distribution(samples):
    result = {}
    for cls in ('P0', 'P1'):
        values = sorted(s['wall_ns'] for s in samples if s['class'] == cls)
        if not values:
            raise ValueError('missing ' + cls + ' samples')
        result[cls] = dict(n=len(values), p50_ms=values[math.ceil(.50*len(values))-1]/1e6,
                          p99_ms=values[math.ceil(.99*len(values))-1]/1e6,
                          max_ms=values[-1]/1e6)
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('artifacts', type=Path)
    p.add_argument('run', type=Path)
    p.add_argument('dest', type=Path)
    p.add_argument('batch')
    args = p.parse_args()
    spec = importlib.util.spec_from_file_location('prior', 'docs/artifacts/net-3b-lat2/retain.py')
    prior = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(prior)
    run = json.loads(args.run.read_text())
    assert run['status'] == 'completed' and run['attempt'] == 1
    jobs = {}
    for job in run['jobs']:
        m = re.fullmatch(r'Build & Test \(linux, amd64, (http|agent), attempt (\d+)\)', job['name'])
        if m:
            assert job['status'] == 'completed'
            jobs[(m[1], int(m[2]))] = job
    expected = {(t, a) for t in ('http', 'agent') for a in range(1, 11)}
    assert set(jobs) == expected
    files = {}
    for src in args.artifacts.glob('tests-*/tests.jsonl'):
        m = re.fullmatch(r'tests-(http|agent)-(\d+)-(\d+)-1', src.parent.name)
        assert m and int(m[3]) == run['databaseId'], src.parent.name
        key = (m[1], int(m[2]))
        assert key not in files
        files[key] = src
    assert set(files) == expected, (set(files), expected)
    args.dest.mkdir(parents=True, exist_ok=True)
    summaries, pooled, outliers = {}, defaultdict(list), []
    for (transport, attempt), src in sorted(files.items()):
        stem = f'{args.batch}-{transport}-{attempt:02}'
        # Hosted race artifacts contain JSON only; fail closed on malformed records.
        records = [json.loads(line) for line in src.read_text().splitlines()]
        assert all(isinstance(r, dict) and 'Action' in r for r in records)
        summary = prior.retain(src, args.dest, stem)
        sample_data = gzip.decompress((args.dest/summary['samples_file']).read_bytes())
        samples = [json.loads(line) for line in sample_data.splitlines()]
        assert len(samples) == summary['sample_count']
        for test in ('TestPeerBackloggedPagesAtRangeCapacity', 'TestPeerBackloggedPagesWithSamePeerExchanges'):
            assert any(r.get('Test') == test and r['Action'] in ('pass', 'fail') for r in records)
            for cls in ('P0', 'P1'):
                assert any(s['test'] == test and s['class'] == cls for s in samples)
        summary['distribution'] = distribution(samples)
        summary['job'] = {k: jobs[(transport, attempt)][k] for k in ('databaseId', 'name', 'conclusion', 'url')}
        summary['outliers'] = [s for s in samples if s['wall_ns'] > (500_000_000 if s['class'] == 'P0' else 1_000_000_000)]
        for s in summary['outliers']:
            outliers.append(dict(transport=transport, attempt=attempt, job_url=summary['job']['url'], **s))
        pooled[transport].extend(samples)
        summaries[f'{transport}-{attempt:02}'] = summary
        (args.dest/(stem+'.summary.json')).write_text(json.dumps(summary, indent=2)+'\n')
    result = dict(batch=args.batch, run={k: run[k] for k in ('databaseId', 'url', 'headSha', 'conclusion', 'attempt')},
                  percentile_method='nearest rank ceil(p*n); every logged sample; P1 probes are small requests',
                  jobs=summaries, distributions={t: distribution(v) for t, v in pooled.items()}, outliers=outliers,
                  all_jobs_pass=all(j['conclusion'] == 'success' for j in jobs.values()),
                  min_share_percent=min(s['min_share_percent'] for s in summaries.values()),
                  all_large_page_producers_complete=all(len(s['completions']) == 3 and all(len(v) == 4 and min(v) > 0 for v in s['completions'].values()) for s in summaries.values()))
    (args.dest/(args.batch+'-summary.json')).write_text(json.dumps(result, indent=2)+'\n')
    print(json.dumps({k: v for k, v in result.items() if k != 'jobs'}, indent=2))


if __name__ == '__main__':
    main()
