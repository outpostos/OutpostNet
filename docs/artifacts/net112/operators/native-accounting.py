import pathlib,json,collections,sys,math
root=pathlib.Path(sys.argv[1]);rows=[json.loads(l) for l in (root/'client.jsonl').read_text().splitlines()]
a=next(x['time'] for x in rows if x['kind']=='window-start');b=next(x['time'] for x in rows if x['kind']=='window-end')
summary={};allrows=[]
for agent in ['node1','node0','node3','node4']:
 flows=collections.defaultdict(lambda:collections.defaultdict(collections.Counter))
 for line in (root/(agent+'-grants.log')).read_text().splitlines():
  v=line.split()
  if len(v)!=7 or v[0]!='NET112':continue
  t=int(v[1])/1e9
  if not a<=t<=b:continue
  flows[tuple(v[3:6])][int(t-a)][v[2]]+=int(v[6])
 for (peer,cls,flow),seconds in flows.items():
  for second in range(min(seconds),max(seconds)+1):
   allrows.append(dict(agent=agent,peer=peer,**{'class':'P'+cls},flow=flow,second=second,granted=seconds[second]['grant'],written=seconds[second]['written']))
 summary[agent]=dict(flows=len(flows),granted_bytes=sum(x['grant'] for s in flows.values() for x in s.values()),written_bytes=sum(x['written'] for s in flows.values() for x in s.values()))
with (root/'native-per-flow-per-second.jsonl').open('w') as f:
 for row in allrows:f.write(json.dumps(row,separators=(',',':'))+'\n')
remote=[json.loads(l) for l in (root/'server.jsonl').read_text().splitlines()]
summary['remote_page_callbacks']=collections.Counter(str(x['class']) for x in remote if x.get('kind')=='request' and x.get('bytes')==768<<10)
summary['stream_received_bytes']=sum(x.get('bytes',0) for x in remote if x.get('kind')=='stream-received')
summary['producers']=[x for x in rows if x['kind']=='producer-summary']
summary['window']=[a,b]
(root/'accounting-summary.json').write_text(json.dumps(summary,indent=2)+'\n')
