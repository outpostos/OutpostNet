#!/usr/bin/env python3
"""Replay the sealed 4i sender trace locally; output contains no log addresses.

Usage: python3 analyze-4i.py node1-native-flows.jsonl > retained-4i.json
Only matched queued/granted intervals are used as backlog evidence. This is
conservative: unmatched/cancelled chunks cannot invent eligible demand.
"""
import collections
import datetime
import hashlib
import json
from pathlib import Path
import sys

START = datetime.datetime.fromisoformat('2026-12-12T21:38:06.644671+00:00').timestamp()
END = datetime.datetime.fromisoformat('2026-12-12T21:38:31.934123+00:00').timestamp()
EXPECTED = '9601113f5eb22278fc40993045e655e8846b61db81b46be5af0820b7c795fc17'


def union(intervals):
    out = []
    for a, b in sorted(intervals):
        if b <= a:
            continue
        if out and a <= out[-1][1]:
            out[-1][1] = max(out[-1][1], b)
        else:
            out.append([a, b])
    return out


def duration(intervals):
    return sum(b-a for a, b in union(intervals))


def analyze(path):
    raw = path.read_bytes()
    assert hashlib.sha256(raw).hexdigest() == EXPECTED, 'sealed sender trace hash differs'
    flows = collections.defaultdict(lambda: collections.defaultdict(list))
    rows = []
    for line in raw.decode().splitlines():
        if ' INFO peer flow ' not in line:
            continue
        node = line.split(' node_id=', 1)[1].split()[0]
        e = json.loads(json.loads(line.split(' event=', 1)[1]))
        if node != 'node1' or e['peer'] == 'node1':
            continue
        e['ts'] = datetime.datetime.fromisoformat(e['at'].replace('Z', '+00:00')).timestamp()
        flows[e['peer'], e['service'], e['class'], e['flow'], e['direction']][e['kind']].append(e)
        rows.append(e)
    busy = []
    waiting = []
    exchanges = []
    other_replication_exchanges = []
    for (peer, service, cls, flow, direction), kinds in sorted(flows.items()):
        if peer != 'node3':
            if service == 'mesh.state' and cls == 2 and kinds['granted']:
                values = {kind: sum(e['bytes'] for e in es if START <= e['ts'] < END)
                          for kind, es in kinds.items() if kind in ('queued', 'granted', 'written')}
                if any(values.values()):
                    other_replication_exchanges.append(dict(peer=peer, flow=flow, direction=direction,
                        first_queued_seconds_from_window=(kinds['queued'][0]['ts']-START if kinds['queued'] else None),
                        bytes=values))
            continue
        # Trace callbacks occur outside the lock. Pair by per-flow chunk order;
        # timestamps can invert by callback scheduling. Ignore inverted waits.
        for g, w in zip(kinds['granted'], kinds['written']):
            busy.append((g['ts'], max(g['ts'], w['ts'])))
        intervals = []
        for q, g in zip(kinds['queued'], kinds['granted']):
            if cls == 2 and service == 'mesh.state' and g['ts'] > q['ts']:
                intervals.append((max(START, q['ts']), min(END, g['ts'])))
        waiting.extend(intervals)
        if cls == 2:
            values = {kind: sum(e['bytes'] for e in es if START <= e['ts'] < END)
                      for kind, es in kinds.items()}
            if any(values.values()):
                exchanges.append(dict(service=service, flow=flow, direction=direction,
                                      bytes=values, matched_queue_seconds=duration(intervals)))
    pool_bytes = own_bytes = 0
    for (peer, service, cls, flow, direction), kinds in flows.items():
        if peer != 'node3' or cls != 2:
            continue
        for g, w in zip(kinds['granted'], kinds['written']):
            if START <= g['ts'] < END and any(a <= g['ts'] <= b for a, b in union(waiting)):
                pool_bytes += w['bytes']
                if service == 'mesh.state':
                    own_bytes += w['bytes']
    overlap = [(max(a, c), min(b, d)) for a, b in union(waiting) for c, d in union(busy)]
    eligible_lower_bound = duration(waiting)-duration(overlap)
    by_second = []
    for second in range(26):
        values = collections.defaultdict(collections.Counter)
        for e in rows:
            if e['peer'] == 'node3' and e['class'] == 2 and second <= e['ts']-START < min(second+1, END-START):
                values[e['service']][e['kind']] += e['bytes']
        other = collections.defaultdict(collections.Counter)
        for e in rows:
            if e['peer'] in ('node0', 'node4') and e['service'] == 'mesh.state' and e['class'] == 2 and e['kind'] in ('granted', 'written') and second <= e['ts']-START < min(second+1, END-START):
                other[e['peer']][e['kind']] += e['bytes']
        by_second.append(dict(second=second, services=dict(values), other_replication_peers=dict(other)))
    return dict(source_sha256=EXPECTED, window_start=START, window_end=END,
                peer='node3', service='mesh.state',
                matched_backlog_dispatch_p2_bytes=pool_bytes,
                matched_backlog_dispatch_mesh_state_bytes=own_bytes,
                conservative_max_active_services=5,
                conservative_fair_share_fraction=own_bytes/(pool_bytes/5),
                matched_queue_seconds=duration(waiting),
                physical_busy_overlap_seconds=duration(overlap),
                diagnostic_eligible_backlog_seconds=eligible_lower_bound,
                unmatched_chunks='excluded from duration; cancellation has no terminal flow event',
                callback_order='callbacks outside lock; reconstructed time is diagnostic, not a native counter',
                exchanges=exchanges, other_replication_exchanges=other_replication_exchanges, seconds=by_second)


if __name__ == '__main__':
    print(json.dumps(analyze(Path(sys.argv[1])), indent=2, sort_keys=True))
