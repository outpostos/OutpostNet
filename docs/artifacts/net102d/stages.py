#!/usr/bin/env python3
"""Extract P0 stage timestamps from one retained Go 1.25 runtime trace."""
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys

path = Path(sys.argv[1])
process = subprocess.Popen(['go', 'tool', 'trace', '-d=parsed', str(path)], stdout=subprocess.PIPE, text=True)
events = []
transitions = []
pattern = re.compile(r'G=(\d+) Log Time=(\d+) Task=\d+ Category="(NET102[cd])" Message=(.*)$')
state_pattern = re.compile(r'StateTransition Time=(\d+) Resource=Goroutine\((\d+)\) Reason="([^"]*)" GoID=\d+ (\w+)->(\w+)')
for line in process.stdout:
    state = state_pattern.search(line)
    if state:
        transitions.append({'time_ns': int(state[1]), 'goroutine': int(state[2]), 'reason': state[3], 'old': state[4], 'new': state[5]})
    found = pattern.search(line)
    if found:
        events.append({'goroutine': int(found[1]), 'time_ns': int(found[2]),
                       'category': found[3], 'message': json.loads(found[4])})
if process.wait():
    raise RuntimeError('trace decoder failed')
end = next(e for e in events if e['category'] == 'NET102c' and 'class=P0 ' in e['message'])
start_utc = re.search(r'start_utc=(\S+)', end['message'])[1]
begin = next(e for e in events if e['message'] == 'begin start_utc=' + start_utc)
stages = [e for e in events if e['category'] == 'NET102d' and begin['time_ns'] <= e['time_ns'] <= end['time_ns']]
for event in stages:
    event['offset_ms'] = (event['time_ns'] - begin['time_ns']) / 1e6

def at(message, last=False):
    return [e['offset_ms'] for e in stages if e['message'] == message][-1 if last else 0]

wall = int(re.search(r'wall_ns=(\d+)', end['message'])[1]) / 1e6
parts = {
    'caller_to_agent_dial_ms': at('dial.begin scheduled=true node=d'),
    'route_open_ms': at('route.end') - at('route.begin'),
    'inner_tls_ms': at('handshake.end') - at('handshake.begin'),
    'scheduled_frame_ms': at('frame.end scheduled=true node=d') - at('frame.begin scheduled=true node=d'),
    'frame_to_remote_decode_ms': at('remote.frame source=a authenticated=true') - at('frame.end scheduled=true node=d'),
    'remote_host_roundtrip_ms': at('handler.end authenticated=true') - at('handler.begin authenticated=true'),
    'remote_reply_to_source_ms': at('response.end scheduled=true node=d') - at('handler.end authenticated=true'),
    'agent_to_caller_response_ms': at('response.end scheduled=false node=d', last=True) - at('handler.end authenticated=false', last=True),
}
parts['other_ms'] = wall - sum(parts.values())
roles = {'caller': begin['goroutine'],
         'source_agent': next(e['goroutine'] for e in stages if e['message'] == 'dial.begin scheduled=true node=d'),
         'remote_agent': next(e['goroutine'] for e in stages if e['message'] == 'handler.begin authenticated=true'),
         'remote_host': [e['goroutine'] for e in stages if e['message'] == 'handler.begin authenticated=false'][-1]}
states = {}
for role, goroutine in roles.items():
    selected = [e for e in transitions if e['goroutine'] == goroutine]
    previous = [e for e in selected if e['time_ns'] <= begin['time_ns']]
    state = previous[-1]['new'] if previous else 'NotExist'
    last = begin['time_ns']
    durations = {}
    window = []
    for event in selected:
        if begin['time_ns'] < event['time_ns'] <= end['time_ns']:
            durations[state] = durations.get(state, 0) + (event['time_ns'] - last) / 1e6
            last, state = event['time_ns'], event['new']
            window.append({**event, 'offset_ms': (last - begin['time_ns']) / 1e6})
    durations[state] = durations.get(state, 0) + (end['time_ns'] - last) / 1e6
    states[role] = {'goroutine': goroutine, 'durations_ms': durations, 'transitions': window}
print(json.dumps({'trace': path.name, 'bytes': path.stat().st_size,
                  'sha256': hashlib.sha256(path.read_bytes()).hexdigest(), 'start_utc': start_utc,
                  'wall_ms': wall, 'first_p0_grant_wait_ms': at('grant node=d size=4') - at('enqueue node=d size=4'), 'stage_durations': parts, 'goroutine_states': states, 'events': stages}, indent=2))
