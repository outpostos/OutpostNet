#!/usr/bin/env python3
"""Restore only the pre-fix cross-peer selector in a disposable Mac checkout."""
import io
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile

root = Path(__file__).resolve().parents[3]
with tempfile.TemporaryDirectory(prefix='net-svc-red-') as directory:
    tree = Path(directory)
    archive = subprocess.check_output(['git', 'archive', 'HEAD'], cwd=root)
    with tarfile.open(fileobj=io.BytesIO(archive)) as source:
        source.extractall(tree, filter='data')
    path = tree / 'pkg/peer/egress.go'
    text = path.read_text()
    start = text.index('\tpeer := ""\n')
    end = text.index('\tfor k, q := range s.queues {\n\t\tif k.class != class', start)
    text = text[:start] + text[end:]
    text = text.replace('\t\tif class == P2 && k.node != peer {\n\t\t\tcontinue\n\t\t}\n', '')
    text = text.replace('\t\tturn := s.p2Peers[j.service]\n\t\tturn.bytes += j.size\n\t\ts.p2Peers[j.service] = turn\n', '')
    path.write_text(text)
    env = dict(os.environ, GOMAXPROCS='2', TMPDIR=directory)
    command = ['go', 'test', '-race', '-p', '1', '-count=1', './pkg/peer',
               '-run', '^TestEgressServiceFairShareAcrossPeers$']
    run = subprocess.run(command, cwd=tree, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    output = run.stdout.replace(directory, '<temporary-checkout>')
    print(output, end='')
    if run.returncode != 1 or 'node3 replication starved' not in output:
        raise SystemExit('did not reproduce the expected starvation')
    print('PASS: original cross-peer FIFO starves an eligible replication chunk')
