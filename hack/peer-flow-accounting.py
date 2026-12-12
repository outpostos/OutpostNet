#!/usr/bin/env python3
"""Aggregate native peer flow traces; never infer receive bytes from grants."""
import argparse
import datetime
import json
import math
import shlex
from collections import defaultdict
from pathlib import Path


def aggregate(lines, start, end):
    if not math.isfinite(start) or not math.isfinite(end) or end <= start:
        raise ValueError('finite start < end required')
    flows = set()
    counters = defaultdict(lambda: defaultdict(int))
    for line in lines:
        if not line.strip():
            continue
        if line.lstrip().startswith('{'):
            row = json.loads(line)
            if row.get('msg') != 'peer flow':
                continue
        else:
            if 'msg="peer flow"' not in line:
                continue
            row = dict(token.split('=', 1) for token in shlex.split(line) if '=' in token)
        event = row['event']
        if isinstance(event, str):
            event = json.loads(event)
        node = row['node_id']
        stamp = datetime.datetime.fromisoformat(event['at'].replace('Z', '+00:00')).timestamp()
        if stamp >= end:
            continue
        flow = (node, event['peer'], event['class'], event['service'], event['direction'], event['flow'])
        if not 0 <= event['class'] <= 3 or event['flow'] <= 0 or event['bytes'] < 0:
            raise ValueError('invalid native flow identity/class/bytes')
        if event['kind'] not in ('submitted', 'queued', 'granted', 'written', 'received', 'rejected'):
            raise ValueError('unknown native byte counter')
        flows.add(flow)
        if stamp >= start:
            counters[(flow, int(stamp-start))][event['kind']] += event['bytes']
    for flow in sorted(flows):
        node, peer, cls, service, direction, exchange = flow
        for second in range(math.ceil(end-start)):
            yield dict(node=node, peer=peer, **{'class': f'P{cls}'}, service=service,
                       direction=direction, flow=exchange, second=second,
                       seconds=min(1, end-start-second),
                       **{kind: counters[(flow, second)][kind] for kind in
                          ('submitted', 'queued', 'granted', 'written', 'received', 'rejected')})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--start', type=float, required=True, help='window start, Unix seconds')
    parser.add_argument('--end', type=float, required=True, help='exclusive end, Unix seconds')
    parser.add_argument('logs', type=Path, nargs='+')
    args = parser.parse_args()
    def lines():
        for path in args.logs:
            with path.open() as source:
                yield from source
    for row in aggregate(lines(), args.start, args.end):
        print(json.dumps(row, sort_keys=True))


if __name__ == '__main__':
    main()
