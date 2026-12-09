#!/usr/bin/env python3
"""Fixed first-P0 differential experiment; never retry or discard an attempt."""
import argparse
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time

TEST = 'TestPeerBackloggedPagesWithSamePeerExchanges'
RESIDENT_TEST = 'TestPeerResidentMembershipRecovery'


def order(shard, pair):
    return ['main', 'pr'] if (shard + pair) % 2 == 0 else ['pr', 'main']


def parse_attempt(raw, code):
    # test2json splits long t.Log lines into multiple Output events.
    output = ''.join(json.loads(line).get('Output', '') for line in raw.splitlines())
    samples = []
    marker = 'NET-3B-LAT sample '
    for line in output.splitlines():
        if marker in line:
            samples.append(json.loads(line.split(marker, 1)[1]))
    first = [s for s in samples if s['class'] == 'P0' and s['sequence'] == 0]
    recovery = [json.loads(line.split('NET-111 recovery ', 1)[1]) for line in output.splitlines() if 'NET-111 recovery ' in line]
    connections = [json.loads(line.split('NET-111 connection ', 1)[1]) for line in output.splitlines() if 'NET-111 connection ' in line]
    return {'recovery': recovery, 'connections': connections, 'exit_code': code, 'integrity_error': len(first) != 1,
            'first_p0': first[0] if len(first) == 1 else None,
            'latency_failures': sum(s['wall_ns'] > 500_000_000 for s in first),
            'samples': samples}


def fisher(a, na, b, nb, alternative='two-sided'):
    """Exact hypergeometric test: failures a/na (main), b/nb (PR)."""
    failures = a + b
    low, high = max(0, failures - nb), min(na, failures)
    # Integer combinations avoid cancellation in sparse tails.
    weights = {x: math.comb(na, x) * math.comb(nb, failures - x)
               for x in range(low, high + 1)}
    observed = weights[a]
    chosen = [w for x, w in weights.items()
              if (x <= a if alternative == 'pr-worse' else w <= observed)]
    return min(1.0, sum(chosen) / sum(weights.values()))


def run(args):
    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=False)
    binaries = {'main': args.main, 'pr': args.pr}
    metadata = {'shard': args.shard, 'pairs': args.pairs, 'controller': args.controller,
                'main_sha': args.main_sha, 'pr_sha': args.pr_sha,
                'go': subprocess.check_output(['go', 'version'], text=True).strip(),
                'cpus': os.cpu_count(), 'binary_sha256': {
                    k: hashlib.sha256(Path(v).read_bytes()).hexdigest() for k, v in binaries.items()}}
    (out / 'metadata.json').write_text(json.dumps(metadata, indent=2) + '\n')
    failed = False
    with (out / 'attempts.jsonl').open('w') as records:
        for pair in range(1, args.pairs + 1):
            for position, source in enumerate(order(args.shard, pair)):
                name = f'{pair:03d}-{position}-{source}.jsonl.gz'
                command = ['go', 'tool', 'test2json', '-t', '-p', 'github.com/outpostos/OutpostNet/internal/agent',
                           binaries[source], '-test.v=test2json', '-test.count=1', '-test.timeout=75s',
                           '-test.run=^(' + TEST + ('|' + RESIDENT_TEST if args.resident and source == 'pr' else '') + ')$']
                if args.trace:
                    command.append('-test.trace=' + str(out / (name + '.trace')))
                started = time.time_ns()
                proc = subprocess.run(command, env={**os.environ, 'OUTPOSTNET_STARTUP_DIAGNOSTIC': '1'},
                                      stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                raw = proc.stdout
                with gzip.GzipFile(filename=str(out / name), mode='wb', mtime=0) as stream:
                    stream.write(raw)
                try:
                    record = parse_attempt(raw.decode(), proc.returncode)
                    if args.resident and source == 'pr':
                        record['integrity_error'] |= len(record['recovery']) != 1 or not record['connections']
                        record['integrity_error'] |= any(s.get('bytes_per_second') != 750000 or s.get('udp_ip_overhead_bytes') != 28 for s in record['recovery'])
                        record['recovery_failures'] = sum(s['link_recovery_to_ready_ns'] > 2_000_000_000 for s in record['recovery'])
                except (ValueError, KeyError) as error:
                    record = {'exit_code': proc.returncode, 'integrity_error': str(error),
                              'first_p0': None, 'latency_failures': 0, 'samples': []}
                record.update({'source': source, 'shard': args.shard, 'pair': pair, 'position': position,
                               'started_unix_ns': started, 'log': name,
                               'raw_sha256': hashlib.sha256(raw).hexdigest()})
                records.write(json.dumps(record) + '\n')
                records.flush()
                failed |= bool(proc.returncode or record['integrity_error'])
            print(f'shard={args.shard} pair={pair}/{args.pairs}', flush=True)
    return int(failed)


def summarize(args):
    records = []
    for path in sorted(Path(args.input).rglob('attempts.jsonl')):
        records.extend(json.loads(line) for line in path.read_text().splitlines())
    seen = set()
    for row in records:
        if row['position'] != order(row['shard'], row['pair']).index(row['source']):
            raise ValueError('source order mismatch')
        key = row['shard'], row['pair'], row['source']
        if key in seen:
            raise ValueError(f'duplicate attempt: {key}')
        seen.add(key)
    summary = {}
    for source in ('main', 'pr'):
        rows = [r for r in records if r['source'] == source]
        values = sorted(r['first_p0']['wall_ns'] for r in rows if r['first_p0'])
        summary[source] = {
            'attempts': len(rows), 'first_p0_samples': len(values),
            'test_failures': sum(r['exit_code'] != 0 for r in rows),
            'integrity_errors': sum(bool(r['integrity_error']) for r in rows),
            'response_errors': sum(r['first_p0']['result'] != 'remote-response' for r in rows if r['first_p0']),
            'latency_failures': sum(r['latency_failures'] for r in rows),
            'p50_ms': values[math.ceil(.50 * len(values)) - 1] / 1e6 if values else None,
            'p99_ms': values[math.ceil(.99 * len(values)) - 1] / 1e6 if values else None,
            'max_ms': values[-1] / 1e6 if values else None,
        }
        summary[source]['all_samples'] = {}
        for class_name in ('P0', 'P1'):
            samples = [s for r in rows for s in r['samples'] if s['class'] == class_name]
            latencies = sorted(s['wall_ns'] for s in samples)
            summary[source]['all_samples'][class_name] = {
                'n': len(samples),
                'response_errors': sum(s['result'] != 'remote-response' for s in samples),
                'p50_ms': latencies[math.ceil(.50 * len(latencies)) - 1] / 1e6 if latencies else None,
                'p99_ms': latencies[math.ceil(.99 * len(latencies)) - 1] / 1e6 if latencies else None,
                'max_ms': latencies[-1] / 1e6 if latencies else None,
            }
        def distribution(values):
            values = sorted(values)
            return {'n': len(values), 'p50_ms': values[math.ceil(.5*len(values))-1]/1e6 if values else None,
                    'p99_ms': values[math.ceil(.99*len(values))-1]/1e6 if values else None,
                    'max_ms': values[-1]/1e6 if values else None}
        recoveries = [s for r in rows for s in r.get('recovery', [])]
        summary[source]['link_recovery_to_ready'] = distribution([s['link_recovery_to_ready_ns'] for s in recoveries])
        summary[source]['recovery_failures'] = sum(r.get('recovery_failures', 0) for r in rows)
        summary[source]['connection_setup'] = distribution([s['Setup'] for r in rows for s in r.get('connections', [])])
        if len(rows) != args.expected or len(values) != args.expected:
            raise ValueError(f'incomplete {source}: {summary[source]}')
    a, b = summary['main'], summary['pr']
    summary['fisher_two_sided'] = fisher(a['latency_failures'], a['attempts'], b['latency_failures'], b['attempts'])
    summary['fisher_pr_worse'] = fisher(a['latency_failures'], a['attempts'], b['latency_failures'], b['attempts'], 'pr-worse')
    print(json.dumps(summary, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    runner = sub.add_parser('run')
    for flag in ('main', 'pr', 'main-sha', 'pr-sha', 'controller', 'output'):
        runner.add_argument('--' + flag, required=True)
    runner.add_argument('--shard', type=int, required=True)
    runner.add_argument('--pairs', type=int, default=100)
    runner.add_argument('--trace', action='store_true')
    runner.add_argument('--resident', action='store_true')
    aggregate = sub.add_parser('summarize')
    aggregate.add_argument('input')
    aggregate.add_argument('--expected', type=int, default=2000)
    args = parser.parse_args()
    if args.command == 'run':
        return run(args)
    summarize(args)
    return 0


if __name__ == '__main__':
    sys.exit(main())
