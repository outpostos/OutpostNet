import sys,pathlib,json,time
r=pathlib.Path(sys.argv[1]);name=sys.argv[2];out=r/'evidence'/name
sys.path[:0]=[str(r/'source/tools/transport'),str(r/'source/tools/split')]
from fleet import NODES,ssh,write
from fixtures import BASE
from priority import judge_backlogged,judge_share
start=json.loads((out/'start.json').read_text())['time']
ssh('node1','sudo systemctl stop range143-publisher || true')
ssh('node3','sudo systemctl stop range143-priority-server || true')
for n in NODES:
 (out/(n+'-grants.log')).write_text(ssh(n,'sudo journalctl -u range1-outpostnet-agent --since @'+str(int(start))+' -o cat --no-pager | grep NET112'))
(out/'publisher.jsonl').write_text(ssh('node1','sudo cat '+BASE+'/'+name+'-publisher.jsonl'))
(out/'server.jsonl').write_text(ssh('node3','sudo cat '+BASE+'/'+name+'-server.jsonl'))
for n in ('node0','node3','node4'):(out/(n+'-consumer.jsonl')).write_text(ssh(n,'sudo cat '+BASE+'/delivery/consumer.jsonl'))
raw=(out/'client.jsonl').read_text()
exec((r/'trial.py').read_text().split('rows=[json.loads(l) for l in raw.splitlines()]')[1].join(['rows=[json.loads(l) for l in raw.splitlines()]','']))
