#!/usr/bin/env python3
"""Replay insufficient selectors without changing the public regressions."""
import io
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile

root = Path(__file__).resolve().parents[3]
archive = subprocess.check_output(['git', 'archive', 'HEAD'], cwd=root)
variants = [
    ('original', '82fd97b66ff2f354f0b7b32e5dfca9352bf907a7', 'TestEgressServiceFairShareAcrossPeers', 'node3 replication starved'),
    ('service-first', '9a1219a9090676acb7381774dd5b9939e0b071af', 'TestEgressServiceFairShareAcrossPeers', 'node3 replication starved'),
    ('peer-first', '55c9d53427f490f0e646e7d57231a175897f101f', 'TestEgressServiceShareWithFanoutProducers', 'fanout multiplied'),
    ('busy-reset', None, 'TestEgressServiceShareSurvivesBusyPeer', 'physical blocking erased'),
]
for label, revision, test, symptom in variants:
    with tempfile.TemporaryDirectory(prefix='net-svc-red-') as directory:
        tree = Path(directory) / 'checkout'
        tree.mkdir()
        with tarfile.open(fileobj=io.BytesIO(archive)) as source:
            source.extractall(tree, filter='data')
        path = tree / 'pkg/peer/egress.go'
        text = path.read_text()
        if revision:
            prior = subprocess.check_output(['git', 'show', revision + ':pkg/peer/egress.go'], cwd=root, text=True)
            begin, end = 'func (s *Scheduler) pick() *writeJob {', 'func (s *Scheduler) MessageSent'
            text = text[:text.index(begin)] + prior[prior.index(begin):prior.index(end)] + text[text.index(end):]
            if label == 'peer-first':
                fields = '\tp2Peer egressTurn\n\tp2Services map[string]egressTurn\n'
                text += '\ntype egressTurn struct { key string; bytes int }\n'
            else:
                fields = '\tp2Service string\n\tp2ServiceBytes int\n'
                if label == 'service-first':
                    fields += '\tp2Peers map[string]peerTurn\n'
                    text += '\ntype peerTurn struct { node string; bytes int }\n'
            text = text.replace('type Scheduler struct {\n', 'type Scheduler struct {\n' + fields, 1)
        else:
            # Incorrectly clamp each service to the global byte clock after a
            # busy period. This discards the peer's relative paid byte turns.
            start = text.index('func (s *Scheduler) pickP2()')
            offset = text.index('\tfor node, tag := range minimum {', start)
            end = text.index('\tvar chosen candidate', offset)
            text = (text[:start] + text[start:offset].replace('clock.base', 's.p2Virtual') +
                    '\tfor node := range minimum { s.p2Clocks[node].offset = 0 }\n' + text[end:])
        path.write_text(text)
        env = dict(os.environ, GOMAXPROCS='2', TMPDIR=directory)
        command = ['go', 'test', '-race', '-p', '1', '-count=1', './pkg/peer', '-run', '^' + test + '$']
        run = subprocess.run(command, cwd=tree, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        output = run.stdout.replace(directory, '<temporary-checkout>')
        print(label + ':\n' + output, end='')
        if run.returncode != 1 or symptom not in output:
            raise SystemExit('did not reproduce expected failure for ' + label)
        print('PASS: insufficient selector reproduces the expected failure')
