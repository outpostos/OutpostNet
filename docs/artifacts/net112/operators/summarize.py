import pathlib,json,datetime,collections,sys
p=pathlib.Path(sys.argv[1]);destination=pathlib.Path(sys.argv[2])
def stamp(x):return datetime.datetime.fromisoformat(x.replace('Z','+00:00')).timestamp()
rows=[json.loads(x) for x in (p/'client.jsonl').read_text().splitlines()]
a=next(x['time'] for x in rows if x['kind']=='window-start');b=next(x['time'] for x in rows if x['kind']=='window-end')
r={'producer_summaries':[x for x in rows if x['kind']=='producer-summary'],'page_max_seconds':{kind:max(x['seconds'] for x in rows if x['kind']==kind) for kind in ['low-page','p1-page']},'window_cancelled':[x for x in rows if x['kind']=='window-cancelled']}
for n in ['node0','node3','node4']:
 c=0
 for line in (p/(n+'-mesh.sse')).read_text().splitlines():
  if not line.startswith('data:'):continue
  e=json.loads(line[5:]);t=stamp(e['nodeTime'])
  if a<=t<=b and e.get('entityArrived',{}).get('entityId','').startswith('urn:outpostos:asset:net112-'+p.name+'-'):c+=1
 r[n+'_replica_arrivals']=c
 r[n+'_consumer_acks']=sum(x.get('kind')=='acked' and a<=stamp(x['time'])<=b for x in map(json.loads,(p/(n+'-consumer.jsonl')).read_text().splitlines()))
server=[json.loads(l) for l in (p/'server.jsonl').read_text().splitlines()];r['remote_page_callbacks']=dict(collections.Counter(str(x['class']) for x in server if x.get('kind')=='request' and x.get('bytes')==768<<10));r['stream_received_bytes']=sum(x.get('bytes',0) for x in server if x.get('kind')=='stream-received')
(destination/'current-summary.json').write_text(json.dumps(r,indent=2)+'\n');(destination/'current-verdict.json').write_bytes((p/'verdict.json').read_bytes())
print(json.dumps(r))
