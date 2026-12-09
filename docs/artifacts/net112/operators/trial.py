import sys,pathlib,json,subprocess,time,shlex
r=pathlib.Path(sys.argv[1]); name=sys.argv[2]
sys.path[:0]=[str(r/'source/tools/transport'),str(r/'source/tools/split'),str(r/'source/tools/batch')]
from fleet import NODES,parallel,ssh,put,write
from fixtures import BASE
from isolation_vm import request
from priority import judge_backlogged,judge_share
out=r/'evidence'/name;out.mkdir()
if name in ('red','fresh'):
 import fixtures
 fixtures.setup(r)
 import priority_vm
 priority_vm.configure(r)
 put('node1','/tmp/range143-continuous.py',(r/'source/tools/transport/continuous.py').read_text())
 for n in ('node1','node3'):
  subprocess.run(['scp','-q',str(r/'bin/egressload'),'ubuntu@'+NODES[n][0]+':/tmp/range143-egressload'],check=True)
# Fresh identities keep every trial's foreground replication observable.
body=(r/'source/tools/transport/continuous.py').read_text().replace('urn:outpostos:asset:range143-isolation-','urn:outpostos:asset:net112-'+name+'-')
put('node1','/tmp/range143-continuous.py',body)
# Readiness uses the existing service probe, before measurement only.
from measure import sample
for i in range(36):
 facts=sample();write(out/'readiness.json',facts)
 if all(v.get('probe',{}).get('pass') for v in facts.values()):break
 time.sleep(5)
else:raise RuntimeError('baseline service readiness')
ssh('node3','sudo systemctl stop range143-priority-server; sudo rm -f /run/range143/priority.sock; sudo systemd-run --collect --unit=range143-priority-server /bin/sh -c '+shlex.quote('/tmp/range143-egressload -mode serve -socket /run/range143/priority.sock > '+BASE+'/'+name+'-server.jsonl'))
ssh('node3',"sudo python3 -c \"import socket;s=socket.socket(socket.AF_UNIX);s.connect('/run/range143/priority.sock');s.close()\"")
probe = "import socket,json,struct,base64;s=socket.socket(socket.AF_UNIX);s.settimeout(3);s.connect('/run/outpostnet/peer.sock');b=json.dumps(dict(node='node3',service='range.priority',**{'class':2},data=base64.b64encode(b'ready').decode())).encode();s.sendall(struct.pack('!I',len(b))+b);h=s.recv(4);assert len(h)==4;size=struct.unpack('!I',h)[0];body=b''\nwhile len(body)<size: body+=s.recv(size-len(body))\nr=json.loads(body);assert base64.b64decode(r.get('data',''))==b'remote-ack',r"
ready_start=time.monotonic()
for attempt in range(120):
 try:
  ssh('node1','sudo python3 -c '+shlex.quote(probe),timeout=10)
  write(out/'peer-ready.json',dict(attempt=attempt,seconds=time.monotonic()-ready_start));break
 except subprocess.CalledProcessError:
  time.sleep(1)
else:raise RuntimeError('actual agent peer route did not become ready')
start=time.time();streams=[]
for n in NODES:
 for component,port in [('net',17960),('mesh',9081)]:
  url=f'http://127.0.0.1:{port}/outpostrange/observation/v1alpha1/'
  rawsnap=ssh(n,'curl -fsS '+url+'snapshot');snaps=[json.loads(l) for l in rawsnap.splitlines()];snap=snaps[0];write(out/(n+'-'+component+'-snapshot.json'),snaps)
  f=(out/(n+'-'+component+'.sse')).open('w')
  streams.append((subprocess.Popen(['ssh','-o','BatchMode=yes','ubuntu@'+NODES[n][0],'curl -NsS --max-time 90 '+url+'events?after_seq='+str(snap['seq'])],stdout=f,stderr=subprocess.DEVNULL),f))
write(out/'start.json',dict(time=start,host=subprocess.getoutput('uptime')))
ssh('node1','sudo systemd-run --collect --unit=range143-publisher python3 /tmp/range143-continuous.py '+BASE+'/'+name+'-publisher.jsonl 90')
time.sleep(10)
injector='http://'+NODES['node1'][0]+':18081/inject';ident='net112-'+name
try:
 ssh('node1','sudo tc qdisc add dev enp1s0 root handle 10: prio bands 3 && sudo tc qdisc add dev enp1s0 parent 10:3 handle 30: netem rate 6mbit && sudo tc filter add dev enp1s0 protocol ip parent 10: prio 3 u32 match ip dst 192.168.122.218/32 flowid 10:3')
 write(out/'shape.json',dict(command=ident,rules=ssh('node1','sudo tc -s qdisc show dev enp1s0; sudo tc -s class show dev enp1s0')))
 raw=ssh('node1','sudo /tmp/range143-egressload -mode load -socket /run/outpostnet/peer.sock -node node3 -service range.priority -duration 45s -page-workers 2',timeout=100)
 (out/'client.jsonl').write_text(raw)
finally:
 ssh('node1','sudo tc qdisc del dev enp1s0 root')
 ssh('node1','sudo systemctl stop range143-publisher')
 ssh('node3','sudo systemctl stop range143-priority-server')
 for p,f in streams:p.terminate();p.wait();f.close()
 for n in NODES:
  (out/(n+'-grants.log')).write_text(ssh(n,'sudo journalctl -u range1-outpostnet-agent --since @'+str(int(start))+' -o cat --no-pager | grep NET112 || true'))
 (out/'publisher.jsonl').write_text(ssh('node1','sudo cat '+BASE+'/'+name+'-publisher.jsonl'))
 (out/'server.jsonl').write_text(ssh('node3','sudo cat '+BASE+'/'+name+'-server.jsonl'))
 for n in ('node0','node3','node4'):(out/(n+'-consumer.jsonl')).write_text(ssh(n,'sudo cat '+BASE+'/delivery/consumer.jsonl'))
rows=[json.loads(l) for l in raw.splitlines()];verdict=judge_backlogged(rows)
a=next(x['time'] for x in rows if x['kind']=='window-start');b=next(x['time'] for x in rows if x['kind']=='window-end')
from datetime import datetime
counters={}
for l in (out/'node1-net.sse').read_text().splitlines():
 if not l.startswith('data:'):continue
 e=json.loads(l[5:]);t=__import__('isolation_data').stamp(e['nodeTime']);m=e.get('metricSample',{})
 if not a<=t<=b or m.get('name')!='net_egress_bytes_while_p1_backlogged_total':continue
 k=(m['name'],m['labels']['peer_node_id'],m['labels']['class']);v=m.get('value',0);counters.setdefault(k,[v,v])[1]=v
verdict['share']=judge_share(counters,4096);verdict['pass']=verdict['pass'] and verdict['share']['pass']
write(out/'verdict.json',verdict);print(json.dumps(verdict),flush=True)
