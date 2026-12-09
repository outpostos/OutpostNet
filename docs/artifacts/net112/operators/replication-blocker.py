"""Replay retained mixed-load Mesh status, without contacting a VM."""
import datetime
import json
import pathlib
import sys

root=pathlib.Path(sys.argv[1]); result={}
for name in ('red-fresh','qualified'):
    rows=[json.loads(line) for line in (root/name/'client.jsonl').read_text().splitlines()]
    start=next(row['time'] for row in rows if row['kind']=='window-start')
    end=next(row['time'] for row in rows if row['kind']=='window-end')
    nodes={}
    for node in ('node1','node0','node3','node4'):
        errors=[]; arrivals=[]; positions=[]
        for line in (root/name/(node+'-mesh.sse')).read_text().splitlines():
            if not line.startswith('data:'): continue
            event=json.loads(line[5:])
            stamp=datetime.datetime.fromisoformat(event['nodeTime'].replace('Z','+00:00')).timestamp()
            if not start<=stamp<=end: continue
            arrival=event.get('entityArrived',{})
            if arrival.get('entityId','').startswith('urn:outpostos:asset:net112-'+name+'-'):
                arrivals.append(arrival)
            status=event.get('meshReplicationStatus',{})
            if status:
                positions.append(dict(time=event['nodeTime'],local=status.get('local'),peers=[dict(peer=p.get('peerAddress'),acknowledgedPosition=p.get('acknowledgedPosition'),caughtUp=p.get('caughtUp')) for p in status.get('peers',[])]))
                for peer in status.get('peers',[]):
                    if peer.get('lastError'):
                        errors.append(dict(time=event['nodeTime'],peer=peer.get('peerAddress'),error=peer['lastError']))
        nodes[node]=dict(fresh_arrivals=len(arrivals),error_status_samples=len(errors),first_error=errors[:1],first_position=positions[:1],last_position=positions[-1:])
    result[name]=dict(window_start=start,window_end=end,nodes=nodes)
print(json.dumps(result,indent=2))
