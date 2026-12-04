#!/usr/bin/env python3
"""Check exact digestcost serial exchange bytes for identical frozen fixtures."""
import json
import sys

original, fixed = [json.load(open(path)) for path in sys.argv[1:]]
assert original['fixture_time'] and original['fixture_time'] == fixed['fixture_time']
for result in (original, fixed):
    assert result['keys_per_replica'] == 200000
    assert result['probe_differences'] == 9
    assert result['protocol'] == '4.0'

def probes(result):
    return {r['node']: r['traffic']['digest_exchange_bytes']
            for r in result['probe_rounds'] if r['phase'] == 'bytes'}

before, after = probes(original), probes(fixed)
assert len(before) == len(after) == 4
assert before == after, (before, after)
print(json.dumps(dict(keys=200000, probe_differences=9,
                     fixture_time=original['fixture_time'],
                     original_bytes=before, fixed_bytes=after,
                     unchanged=True), indent=2))
