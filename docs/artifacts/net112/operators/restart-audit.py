import concurrent.futures,datetime,hashlib,json,pathlib,re,shlex,subprocess,sys
# First verify/extract the VM archive using vm-archive-index.json.
prior=json.loads(pathlib.Path(sys.argv[1]).read_text())
out=pathlib.Path(sys.argv[2]);out.mkdir(parents=True,exist_ok=True)
nodes={'node1':('192.168.122.119','outpost-node1'),'node0':('192.168.122.155','outpost-node2'),'node3':('192.168.122.218','outpost-node3'),'node4':('192.168.122.44','outpost-node4')}
units='range1-outpostlet range1-outpostmesh range1-outpostnet-agent range1-outpostnet-service range-agent chrony'
def ssh(n,cmd,data=None,timeout=60):
 inner=['ssh','-o','BatchMode=yes','-o','ConnectTimeout=8','ubuntu@'+nodes[n][0],cmd]
 return subprocess.check_output(['ssh','-o','BatchMode=yes','e5box',shlex.join(inner)],input=data,text=True,timeout=timeout)
def audit(n):
 assert ssh(n,'hostname').strip()==nodes[n][1]
 expected=prior[n]['expected']
 script="import hashlib,json,sys; print(json.dumps({p:hashlib.sha256(open(p,'rb').read()).hexdigest() for p in json.load(sys.stdin)}))"
 actual=json.loads(ssh(n,'sudo python3 -c '+shlex.quote(script),json.dumps(list(expected))))
 active=ssh(n,'systemctl is-active '+units).splitlines()
 config=ssh(n,'sudo cat /etc/range1/outpostlet.yaml')
 intervals={key:int(re.search(r'^  '+key+r': (\d+)$',config,re.M)[1]) for key in ('syncIntervalSec','antiEntropyIntervalSec')}
 rules=ssh(n,'sudo iptables -S');qdisc=ssh(n,'sudo tc qdisc show dev enp1s0')
 helpers=ssh(n,'systemctl is-active range143-publisher range143-priority-server range143-peer-proxy range143-metadata-proxy range143-delivery range143-consumer range91-proxy range91-monitor || true').splitlines()
 chrony=ssh(n,'chronyc tracking; sudo chronyc -n authdata')
 paths=ssh(n,"sudo sh -c 'for p in /var/lib/range2/range143 /run/range143 /tmp/net112-agent /tmp/net112-range-agent /tmp/range143-egressload; do test ! -e \"$p\" || echo \"$p\"; done'")
 passed=actual==expected and active==['active']*6 and intervals==dict(syncIntervalSec=2,antiEntropyIntervalSec=5) and not any(c in rules for c in ('RANGE91_','OUTPOST_D4','OUTPOST_D10','OUTPOST_RANGE_NETEM')) and 'netem' not in qdisc and 'htb' not in qdisc and 'active' not in helpers and 'Normal' in chrony and not paths
 return dict(passed=passed,expected=expected,actual=actual,services=active,intervals=intervals,rules=rules,qdisc=qdisc,helpers=helpers,chrony=chrony,remaining_fixture_paths=paths)
def probe(n):
 raw=ssh(n,'sudo /opt/range1/bin/phase1 -prefix net112-resumed-'+n+' -duration 120s -address 127.0.0.1:19081',timeout=165)
 (out/(n+'-restored-clients.jsonl')).write_text(raw)
 rows=[json.loads(l) for l in raw.splitlines()]
 return dict(attempts=len(rows),successes=sum(r.get('result')=='ok' for r in rows))
def parallel(fn):
 with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:return dict(zip(nodes,pool.map(fn,nodes)))
phase=sys.argv[3]
if phase=='audit':
 result=parallel(audit)
 (out/'restart-baseline-audit.json').write_text(json.dumps(dict(utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),nodes=result),indent=2)+'\n')
 print({n:v['passed'] for n,v in result.items()},flush=True)
 assert all(v['passed'] for v in result.values())
elif phase=='probes':
 result=parallel(probe)
 (out/'restored-probes.json').write_text(json.dumps(result,indent=2)+'\n');print(result,flush=True)
 assert all(v==dict(attempts=600,successes=600) for v in result.values())
