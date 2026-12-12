#!/usr/bin/env python3
"""Replay both insufficient P2 selectors in disposable local checkouts."""
import io
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile

root = Path(__file__).resolve().parents[3]
archive = subprocess.check_output(['git', 'archive', 'HEAD'], cwd=root)
selectors = [('original', '82fd97b66ff2f354f0b7b32e5dfca9352bf907a7'),
             ('service-first', '9a1219a9090676acb7381774dd5b9939e0b071af')]
for label, revision in selectors:
    with tempfile.TemporaryDirectory(prefix='net-svc-red-') as directory:
        tree = Path(directory) / 'checkout'
        tree.mkdir()
        with tarfile.open(fileobj=io.BytesIO(archive)) as source:
            source.extractall(tree, filter='data')
        path = tree / 'pkg/peer/egress.go'
        text = path.read_text()
        prior = subprocess.check_output(['git', 'show', revision + ':pkg/peer/egress.go'], cwd=root, text=True)
        begin = 'func (s *Scheduler) pick() *writeJob {'
        end = 'func (s *Scheduler) MessageSent'
        selector = prior[prior.index(begin):prior.index(end)]
        text = text[:text.index(begin)] + selector + text[text.index(end):]
        fields = '\tp2Service string\n\tp2ServiceBytes int\n'
        if label == 'service-first':
            fields += '\tp2Peers map[string]peerTurn\n'
            text += '\ntype peerTurn struct { node string; bytes int }\n'
        text = text.replace('type Scheduler struct {\n', 'type Scheduler struct {\n' + fields, 1)
        path.write_text(text)
        env = dict(os.environ, GOMAXPROCS='2', TMPDIR=directory)
        command = ['go', 'test', '-race', '-p', '1', '-count=1', './pkg/peer',
                   '-run', '^TestEgressServiceFairShareAcrossPeers$']
        run = subprocess.run(command, cwd=tree, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        output = run.stdout.replace(directory, '<temporary-checkout>')
        print(label + ':\n' + output, end='')
        if run.returncode != 1 or 'node3 replication starved' not in output:
            raise SystemExit('did not reproduce expected starvation for ' + label)
        print('PASS: insufficient selector violates per-peer replication share')
