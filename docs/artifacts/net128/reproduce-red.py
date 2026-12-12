#!/usr/bin/env python3
"""Replay the final regression with the old selector and identical tracing."""
import os
from pathlib import Path
import subprocess
import tempfile

BASE = '343a0a4d6cecd0d2ca130385bd5802670279ac65'
CANDIDATE = '9ce9b20539657d41393a6daf6500330f8873f018'
REPO = Path(__file__).resolve().parents[3]


def show(rev, path):
    return subprocess.check_output(['git', 'show', rev + ':' + path], cwd=REPO)


def main():
    with tempfile.TemporaryDirectory(prefix='net128-red-') as directory:
        root = Path(directory)
        archive = subprocess.Popen(['git', 'archive', BASE, 'pkg', 'internal', 'go.mod', 'go.sum'],
                                   cwd=REPO, stdout=subprocess.PIPE)
        subprocess.run(['tar', '-x', '-C', directory], stdin=archive.stdout, check=True)
        archive.stdout.close()
        if archive.wait():
            raise RuntimeError('git archive failed')
        for path in ('pkg/peer/flow.go', 'pkg/peer/peer.go', 'pkg/peer/resident.go',
                     'pkg/peer/server.go', 'pkg/peer/egress.go', 'pkg/state/peer_fairness_test.go'):
            (root / path).write_bytes(show(CANDIDATE, path))
        path = root / 'pkg/peer/egress.go'
        candidate = path.read_text()
        original = show(BASE, 'pkg/peer/egress.go').decode()
        finish = '\tif chosen == nil {\n\t\treturn nil\n\t}'
        begin = candidate.index('\t// Within P2 rotate')
        end = candidate.index(finish, begin)
        old_begin = original.index('\t// Serve ready chunks')
        old_end = original.index(finish, old_begin)
        candidate = candidate[:begin] + original[old_begin:old_end] + candidate[end:]
        candidate = candidate.replace('s.queues[k] = append(q[:chosenIndex], q[chosenIndex+1:]...)',
                                      's.queues[k] = q[1:]')
        path.write_text(candidate)
        result = subprocess.run(['go', 'test', '-race', '-count=1', '-v', './pkg/state', '-run',
                                 '^TestPeerReplicationFairShareWithPageProducers$'], cwd=root,
                                env=os.environ, text=True, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT)
        print(result.stdout.replace(directory, '<temporary-fixture>'), end='')
        if result.returncode == 0 or 'replication under page load:' not in result.stdout:
            raise RuntimeError('expected the in-window replication failure, not success or a setup error')
        print('Expected starvation reproduced with the old selector; instrumentation is identical.')


if __name__ == '__main__':
    main()
