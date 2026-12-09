#!/usr/bin/env python3
"""Replay NET-114R from complete downloaded Actions artifacts and metadata."""
import argparse
from collections import Counter, defaultdict
import gzip
import hashlib
import json
import math
from pathlib import Path
import re

SOURCE = '63f0fa2aac149f837be486ee17e5539ecc21d02c'
TESTS = {
    'TestEgressP1ShareAfterP3DuringConnectionPreparation',
    'TestEgressP1SetupCreditSurvivesEmptyReadyQueue',
    'TestEgressP1SetupDoesNotEarnCredit',
}
FIXTURES = {
    'TestPeerBackloggedPagesAtRangeCapacity',
    'TestPeerBackloggedPagesWithSamePeerExchanges',
}


def digest(data):
    return hashlib.sha256(data).hexdigest()


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + '\n')


def sanitize(raw):
    clean = re.sub(rb'/Users/[^\s"\\]+', b'<local-path>', raw)
    clean = re.sub(rb'/root/[^\s"\\]+', b'<root-path>', clean)
    clean = re.sub(rb'/home/runner/[^\s"\\]+', b'<runner-path>', clean)
    clean = re.sub(rb'/var/folders/[^\s"\\]+', b'<test-path>', clean)
    clean = re.sub(rb'/(?:private/)?tmp/[^\s"\\]+', b'<test-path>', clean)
    return clean


def retain(src, dest, stem):
    raw = src.read_bytes()
    clean = sanitize(raw)
    packed = gzip.compress(clean, mtime=0)
    files = []
    for i in range(0, len(packed), 1_000_000):
        name = stem + ('.gz' if len(packed) <= 1_000_000 else f'.gz.part{i // 1_000_000 + 1:02}')
        (dest / name).write_bytes(packed[i:i + 1_000_000])
        files.append(name)
    return dict(original_sha256=digest(raw), sanitized_sha256=digest(clean),
                gzip_sha256=digest(packed), original_bytes=len(raw), files=files)


def parse(src):
    counts = defaultdict(Counter)
    samples, shares, completions, failures = [], [], [], []
    dispatch, connections, recoveries = [], [], []
    outputs = defaultdict(str)
    malformed = []
    for line_number, line in enumerate(sanitize(src.read_bytes()).decode().splitlines(), 1):
        try:
            event = json.loads(line)
        except ValueError:
            # local-test-gate's final verdict is not a Go JSON event.
            if line.startswith('NET-3B-LAT2 local timing:'):
                continue
            malformed.append(line_number)
            continue
        package, test = event.get('Package', ''), event.get('Test', '')
        counts[(package, test)][event['Action']] += 1
        if event['Action'] == 'fail':
            failures.append(dict(package=package, test=test))
        outputs[(package, test)] += event.get('Output', '')
    for (package, test), output in outputs.items():
        for line in output.splitlines():
            if 'NET-3B-LAT sample ' in line:
                sample = json.loads(line.split('NET-3B-LAT sample ', 1)[1])
                sample.update(package=package, test=test)
                samples.append(sample)
            if 'NET-111 connection ' in line:
                connections.append(json.loads(line.split('NET-111 connection ', 1)[1]))
            if 'NET-111 recovery ' in line:
                recoveries.append(json.loads(line.split('NET-111 recovery ', 1)[1]))
            match = re.search(r'local dispatch n=(\d+) p50=(\S+) p99=(\S+) max=(\S+)', line)
            if match:
                def ms(value):
                    m = re.fullmatch(r'([0-9.]+)(ns|µs|us|ms|s)', value)
                    return float(m[1]) * {'ns': 1e-6, 'µs': .001, 'us': .001, 'ms': 1, 's': 1000}[m[2]]
                dispatch.append(dict(n=int(match[1]), p50_ms=ms(match[2]), p99_ms=ms(match[3]), max_ms=ms(match[4])))
            match = re.search(r'P1=(\d+) total=(\d+)', line)
            if match:
                p1, total = map(int, match.groups())
                shares.append(dict(test=test, p1_bytes=p1, total_bytes=total,
                                   percent=100 * p1 / total if total else None,
                                   measurement='whole-window upper bound' if test == 'TestEgressFailedPreparationDoesNotBankCredit' else 'eligible-backlog lower bound',
                                   passes=(10 * p1 <= 3 * total + 81920) if test == 'TestEgressFailedPreparationDoesNotBankCredit' else (total > 0 and 10 * (p1 + 4096) >= 3 * total)))
            match = re.search(r'remote completions=\[([\d ]+)\]', line)
            if match:
                completions.append(dict(test=test, producers=list(map(int, match[1].split()))))
    violations = [s for s in samples if s['wall_ns'] > (500_000_000 if s['class'] == 'P0' else 1_000_000_000)]
    return dict(counts=[dict(package=p, test=t, **dict(c)) for (p, t), c in sorted(counts.items())],
                samples=samples, shares=shares, completions=completions,
                dispatch=dispatch, connections=connections, recoveries=recoveries,
                failures=failures, latency_violations=violations, malformed_lines=malformed)



def compact_counts(result):
    package_counts = defaultdict(Counter)
    test_counts = Counter()
    for row in result.pop('counts'):
        if row['test']:
            for action in ['run', 'pass', 'skip', 'fail']:
                package_counts[row['package']][action] += row.get(action, 0)
                test_counts[action] += row.get(action, 0)
        else:
            package_counts[row['package']]['package_result'] = 'fail' if row.get('fail') else 'pass' if row.get('pass') else 'skip'
    result['test_totals'] = dict(test_counts)
    result['packages'] = {package: dict(counts) for package, counts in package_counts.items()}


def distribution(samples, cls):
    values = sorted(s['wall_ns'] for s in samples if s['class'] == cls)
    assert values, f'no {cls} samples'
    return dict(count=len(values), p50_ms=values[math.ceil(.50 * len(values)) - 1] / 1e6,
                p99_ms=values[math.ceil(.99 * len(values)) - 1] / 1e6, max_ms=values[-1] / 1e6)


def summarize(download, metadata, dest):
    dest.mkdir(parents=True, exist_ok=True)
    full_run = json.loads((metadata / 'agent-ten.json').read_text())
    stress_run = json.loads((metadata / 'share-stress.json').read_text())
    for run in [full_run, stress_run]:
        assert run['headSha'] == SOURCE and run['attempt'] == 1
        assert run['status'] == 'completed'
    full_jobs = [j for j in full_run['jobs'] if j['name'].startswith('Build & Test (linux, amd64,')]
    stress_jobs = [j for j in stress_run['jobs'] if re.fullmatch(r'P1 share stress \((normal|contended), 2000 attempts\)', j['name'])]
    assert len(full_jobs) == 20 and len(stress_jobs) == 2
    full, stress = [], []
    by_transport = defaultdict(list)
    for transport in ['http', 'agent']:
        for attempt in range(1, 11):
            stem = f'{transport}-{attempt:02}'
            job = next(j for j in full_jobs if j['name'] == f'Build & Test (linux, amd64, {transport}, attempt {attempt})')
            matches = list((download / 'agent-ten').glob(f'tests-{transport}-{attempt}-*-1/tests.jsonl'))
            assert len(matches) == 1, (stem, matches)
            result = parse(matches[0])
            result.update(transport=transport, attempt=attempt, job=job,
                          retained=retain(matches[0], dest, stem + '.complete.jsonl'))
            result['distributions_ms'] = {cls: distribution(result['samples'], cls) for cls in ['P0', 'P1']}
            result['passed'] = (
                job['conclusion'] == 'success' and not result['failures']
                and not result['malformed_lines'] and not result['latency_violations']
                and len(result['dispatch']) == 1 and result['dispatch'][0]['n'] == 100
                and result['dispatch'][0]['p99_ms'] <= 5
                and len([r for r in result['recoveries'] if 'link_recovery_to_ready_ns' in r]) == 1
                and all(0 <= r['link_recovery_to_ready_ns'] <= 2_000_000_000 for r in result['recoveries'] if 'link_recovery_to_ready_ns' in r)
                and bool(result['connections']) and all(s['Ready'] for s in result['connections'])
                and {s['test'] for s in result['samples']} == FIXTURES
                and FIXTURES <= {c['test'] for c in result['completions']}
                and all(all(n > 0 for n in c['producers']) for c in result['completions'])
                and {s['test'] for s in result['shares'] if s['test'] in FIXTURES} == FIXTURES
                and all(s['passes'] for s in result['shares'])
                and all(c.get('run', 0) == c.get('pass', 0) + c.get('skip', 0) + c.get('fail', 0) for c in result['counts'] if c['test'])
            )
            by_transport[transport].extend(result['samples'])
            samples = result.pop('samples')
            compact_counts(result)
            (dest / (stem + '.samples.jsonl.gz')).write_bytes(gzip.compress(
                ''.join(json.dumps(s, sort_keys=True) + '\n' for s in samples).encode(), mtime=0))
            write_json(dest / (stem + '.summary.json'), result)
            full.append(result)
    for mode in ['normal', 'contended']:
        matches = list((download / 'share-stress').glob(f'share-stress-{mode}-*-1/stress.jsonl'))
        assert len(matches) == 1
        result = parse(matches[0])
        job = next(j for j in stress_jobs if j['name'] == f'P1 share stress ({mode}, 2000 attempts)')
        result.update(mode=mode, job=job, retained=retain(matches[0], dest, 'stress-' + mode + '.complete.jsonl'),
                      runner=retain(matches[0].with_name('runner.txt'), dest, 'stress-' + mode + '.runner'))
        test_counts = [c for c in result['counts'] if c['test']]
        result['passed'] = (job['conclusion'] == 'success' and not result['failures'] and not result['malformed_lines']
                            and {c['test'] for c in test_counts} == TESTS
                            and all(c.get('run') == c.get('pass') == 2000 for c in test_counts)
                            and len(result['shares']) == 4000 and all(s['passes'] for s in result['shares']))
        result['share_assertions'] = len(result['shares'])
        result['minimum_share'] = min(result['shares'], key=lambda x: x['percent'])
        result['minimum_share_by_test'] = {test: min((s for s in result['shares'] if s['test'] == test), key=lambda x: x['percent']) for test in {s['test'] for s in result['shares']}}
        del result['shares']
        write_json(dest / ('stress-' + mode + '.summary.json'), result)
        stress.append(result)
    summary = dict(source=SOURCE, percentile_method='nearest rank: sorted[ceil(p*n)-1]; all emitted samples retained',
                   p1_sample_scope='All instrumented P1 calls are the four periodic 8 KiB small-P1 producers; large P1 pages have completion counts, not per-call latency samples.',
                   transport_note='HTTP/agent are full-suite environment variants. Both agent egress latency fixtures use agent/QUIC in either suite.',
                   agent_ten_run=full_run['url'], share_stress_run=stress_run['url'],
                   largest_dispatch_p99_ms=max(d['p99_ms'] for j in full for d in j['dispatch']),
                   full_jobs_passed=sum(j['passed'] for j in full), full_jobs_expected=20,
                   stress_modes_passed=sum(j['passed'] for j in stress),
                   stress_executions=sum(c.get('run', 0) for j in stress for c in j['counts'] if c['test']), stress_executions_expected=12000,
                   transports={t: dict(distributions_ms={c: distribution(ss, c) for c in ['P0', 'P1']},
                                       results=dict(Counter(s['result'] for s in ss)),
                                       minimum_native_share=min((dict(s, attempt=j['attempt']) for j in full if j['transport'] == t for s in j['shares'] if s['measurement'] == 'eligible-backlog lower bound'), key=lambda x: x['percent']),
                                       minimum_share=min((dict(s, attempt=j['attempt']) for j in full if j['transport'] == t for s in j['shares'] if s['test'] in FIXTURES), key=lambda x: x['percent']))
                               for t, ss in by_transport.items()},
                   stress_minimum_share=min((j['minimum_share'] for j in stress), key=lambda x: x['percent']),
                   all_passed=all(j['passed'] for j in full + stress))
    write_json(dest / 'summary.json', summary)
    return summary


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('download', type=Path)
    parser.add_argument('metadata', type=Path)
    parser.add_argument('destination', type=Path)
    args = parser.parse_args()
    print(json.dumps(summarize(args.download, args.metadata, args.destination), indent=2))
