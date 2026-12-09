#!/usr/bin/env python3
"""Fixed 6 Mbit/s recovery qualification; retain every fresh-process attempt."""
import argparse
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import sys


def parse(raw, code):
    output = ''.join(json.loads(line).get('Output', '') for line in raw.splitlines())
    samples = [json.loads(line.split('NET-111 recovery ', 1)[1])
               for line in output.splitlines() if 'NET-111 recovery ' in line]
    valid = len(samples) == 1 and samples[0].get('bytes_per_second') == 750000 and samples[0].get('udp_ip_overhead_bytes') == 28
    sample = samples[0] if len(samples) == 1 else None
    bounds = {'first_p0_ns': 500000000, 'ready_to_response_ns': 500000000,
              'link_recovery_to_ready_ns': 2000000000}
    failures = [name for name, bound in bounds.items()
                if sample is not None and not 0 <= sample.get(name, -1) <= bound]
    return {'exit_code': code, 'integrity_error': not valid, 'budget_failures': failures,
            'sample': sample, 'all_samples': samples}


def run(args):
    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=False)
    metadata = {'head': args.head, 'shard': args.shard, 'attempts': args.attempts,
                'cpus': os.cpu_count(), 'binary_sha256': hashlib.sha256(Path(args.binary).read_bytes()).hexdigest(),
                'go': subprocess.check_output(['go', 'version'], text=True).strip()}
    (out / 'metadata.json').write_text(json.dumps(metadata, indent=2) + '\n')
    failed = False
    with (out / 'records.jsonl').open('w') as records:
        for attempt in range(1, args.attempts + 1):
            command = ['go', 'tool', 'test2json', '-t', '-p', 'github.com/outpostos/OutpostNet/internal/agent',
                       args.binary, '-test.v=test2json', '-test.count=1', '-test.timeout=30s',
                       '-test.run=^TestPeerResidentMembershipRecovery$']
            result = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            name = f'{attempt:03d}.jsonl.gz'
            (out / name).write_bytes(gzip.compress(result.stdout, mtime=0))
            try:
                record = parse(result.stdout.decode(), result.returncode)
            except (ValueError, KeyError) as error:
                record = {'exit_code': result.returncode, 'integrity_error': str(error),
                          'budget_failures': [], 'sample': None, 'all_samples': []}
            record.update({'shard': args.shard, 'attempt': attempt, 'log': name,
                           'raw_sha256': hashlib.sha256(result.stdout).hexdigest()})
            records.write(json.dumps(record) + '\n')
            records.flush()
            failed |= bool(result.returncode or record['integrity_error'] or record['budget_failures'])
            print(f'shard={args.shard} attempt={attempt}/{args.attempts}', flush=True)
    return int(failed)


def summarize(args):
    rows = [json.loads(line) for path in sorted(Path(args.input).rglob('records.jsonl'))
            for line in path.read_text().splitlines()]
    if len(rows) != args.expected or len({(r['shard'], r['attempt']) for r in rows}) != args.expected:
        raise ValueError('incomplete or duplicate recovery attempts')
    summary = {'attempts': len(rows), 'test_failures': sum(bool(r['exit_code']) for r in rows),
               'integrity_errors': sum(bool(r['integrity_error']) for r in rows),
               'budget_failures': sum(bool(r['budget_failures']) for r in rows)}
    for field in ('first_p0_ns', 'ready_to_response_ns', 'link_recovery_to_ready_ns', 'setup_ns'):
        values = sorted(r['sample'][field] for r in rows if r['sample'] is not None)
        summary[field] = {'n': len(values), 'p50_ms': values[math.ceil(.5*len(values))-1]/1e6 if values else None,
                          'p99_ms': values[math.ceil(.99*len(values))-1]/1e6 if values else None,
                          'max_ms': values[-1]/1e6 if values else None}
    print(json.dumps(summary, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    runner = sub.add_parser('run')
    for flag in ('binary', 'head', 'output'):
        runner.add_argument('--' + flag, required=True)
    runner.add_argument('--shard', type=int, required=True)
    runner.add_argument('--attempts', type=int, default=100)
    aggregate = sub.add_parser('summarize')
    aggregate.add_argument('input')
    aggregate.add_argument('--expected', type=int, default=2000)
    args = parser.parse_args()
    return run(args) if args.command == 'run' else summarize(args)


if __name__ == '__main__':
    sys.exit(main())
