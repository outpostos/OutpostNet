#!/usr/bin/env python3
"""Four isolated engine processes, continuous 100-member publications, no VMs."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import time
import urllib.request


def request(port, path, body=None, timeout=30):
    data = None if body is None else json.dumps(body).encode()
    with urllib.request.urlopen(f'http://127.0.0.1:{port}{path}', data=data, timeout=timeout) as response:
        raw = response.read()
        return json.loads(raw) if raw else None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', required=True)
    parser.add_argument('--out', required=True)
    parser.add_argument('--keys', type=int, default=200000)
    parser.add_argument('--budget', type=float, default=600)
    parser.add_argument('--base-port', type=int, default=19001)
    parser.add_argument('--batch-delay', type=float, default=.01)
    args = parser.parse_args()
    if args.keys <= 0 or args.budget <= 0 or args.batch_delay < 0:
        parser.error('keys/budget must be positive and batch-delay nonnegative')
    out = Path(args.out); out.mkdir(parents=True, exist_ok=False)
    ports = list(range(args.base_port, args.base_port + 4))
    processes, logs = [], []
    started = time.monotonic()
    result = dict(keys=args.keys, batch=100, push_seconds=2, pull_seconds=3,
                  client_timeout_seconds=10, batch_delay=args.batch_delay,
                  host='local Mac', gomaxprocs=1, samples=[])
    try:
        for i, port in enumerate(ports):
            log = (out / f'node{i+1}.log').open('w'); logs.append(log)
            peers = ','.join(f'http://127.0.0.1:{p}' for p in ports if p != port)
            processes.append(subprocess.Popen([args.binary, '-addr', f'127.0.0.1:{port}', '-id', f'node{i+1}', '-peers', peers, '-profile', str(out / f'node{i+1}.pprof')], stdout=log, stderr=log, env={**os.environ, 'GOMAXPROCS': '1'}))
        for port in ports:
            for attempt in range(100):
                try:
                    request(port, '/stats'); break
                except OSError:
                    if attempt == 99: raise
                    time.sleep(.1)
        for port in ports: request(port, '/start')
        published = 0
        last_sample = started
        while published < args.keys:
            size = min(100, args.keys - published)
            request(ports[0], '/publish', dict(Start=published, Count=size), timeout=120)
            published += size
            time.sleep(args.batch_delay)
            now = time.monotonic()
            if now - last_sample >= 10:
                sample = dict(elapsed=now-started, published=published, nodes=[request(p, '/stats') for p in ports])
                result['samples'].append(sample); print(json.dumps(sample), flush=True);last_sample=now
        publication_end = time.monotonic()
        result['publication_seconds'] = publication_end-started
        while True:
            nodes = [request(p, '/stats') for p in ports]
            elapsed = time.monotonic()-publication_end
            sample = dict(after_publication=elapsed, nodes=nodes)
            result['samples'].append(sample);print(json.dumps(sample), flush=True)
            if all(n['visible'] == args.keys for n in nodes):
                final = [request(p, '/stats?hash=1', timeout=120) for p in ports]
                if len({n['content_sha256'] for n in final}) == 1 and all(n['content_count'] == args.keys for n in final):
                    result.update(converged=True, convergence_seconds=time.monotonic()-publication_end, total_seconds=time.monotonic()-started, nodes=final)
                    break
            if elapsed >= args.budget:
                result.update(converged=False, convergence_seconds=elapsed, nodes=nodes);break
            time.sleep(2)
        result['pass'] = result['converged'] and not any(n['push_errors'] for n in result['nodes']) and result['convergence_seconds'] <= args.budget
    finally:
        for p in ports:
            try: request(p, '/stop', timeout=30)
            except OSError: pass
        for p in processes: p.terminate()
        for p in processes: p.wait(timeout=30)
        for log in logs: log.close()
        (out / 'result.json').write_text(json.dumps(result, indent=2)+'\n')
    if not result['pass']: raise SystemExit('replication acceptance failed')

if __name__ == '__main__': main()
