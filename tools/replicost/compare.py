#!/usr/bin/env python3
"""Assert the NET-PERF-1 local convergence/timeout criteria against protocol 3.0."""
import json
import sys

baseline, original, fixed = [json.load(open(path)) for path in sys.argv[1:]]
for result in (baseline, original, fixed):
    assert (result['keys'], result['batch'], result['push_seconds'], result['pull_seconds'],
            result['client_timeout_seconds'], result['gomaxprocs']) == (200000, 100, 2, 3, 10, 1)
    assert len(result['nodes']) == 4
    assert result['converged']
    assert all(n['content_count'] == 200000 for n in result['nodes'])
    assert len({n['content_sha256'] for n in result['nodes']}) == 1
assert baseline['pass']
assert fixed['pass']
assert fixed['convergence_seconds'] <= 600
assert fixed['convergence_seconds'] <= baseline['convergence_seconds']
print(json.dumps({label: {
    'publication_seconds': r['publication_seconds'],
    'convergence_seconds': r['convergence_seconds'],
    'total_seconds': r['total_seconds'],
    'cpu_seconds': [n['cpu_seconds'] for n in r['nodes']],
    'push_errors': [n['push_errors'] for n in r['nodes']],
    'content_sha256': r['nodes'][0]['content_sha256'],
    'pass': r['pass']
} for label, r in zip(('baseline', 'original', 'fixed'), (baseline, original, fixed))}, indent=2))
