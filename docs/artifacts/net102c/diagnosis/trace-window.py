import argparse,json,re,sys
from pathlib import Path
p=argparse.ArgumentParser();p.add_argument('sample_summary');p.add_argument('dest');a=p.parse_args()
target=json.load(open(a.sample_summary))['first_P0_max'];utc=target['start_utc'];events=[];active=False;start=None;end=None;goid=None;current=None
header=re.compile(r'^M=(-?\d+) P=(-?\d+) G=(-?\d+) (\w+) Time=(\d+)\b')
def flush():
 if current is not None and active:events.append(current.copy())
for line in sys.stdin:
 m=header.match(line)
 if not m:
  if current is not None:current['stack'].append(line.rstrip())
  continue
 flush();current=dict(header=line.rstrip(),goid=int(m[3]),kind=m[4],time=int(m[5]),stack=[])
 if 'Category="NET102c"' in line and 'begin start_utc='+utc in line:
  active=True;start=int(m[5]);goid=int(m[3])
 if active and 'Category="NET102c"' in line and 'end start_utc='+utc+' ' in line:
  end=int(m[5]);events.append(current);break
assert start is not None and end is not None,(utc,start,end)
states=[];durations={};last=start;state='Running'
for e in events:
 if e['kind']!='StateTransition':continue
 m=re.search(r'GoID=(\d+) (\w+)->(\w+) Reason="([^"]*)"',e['header'])
 if not m or int(m[1])!=goid:continue
 duration=e['time']-last;durations[state]=durations.get(state,0)+duration
 states.append(dict(time_ms=(e['time']-start)/1e6,old=m[2],new=m[3],reason=m[4],stack=e['stack']))
 last=e['time'];state=m[3]
durations[state]=durations.get(state,0)+(end-last)
result=dict(sample=target,goid=goid,trace_window_ns=end-start,durations_ms={k:v/1e6 for k,v in durations.items()},transitions=states,event_count=len(events))
Path(a.dest).write_text(json.dumps(result,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items() if k not in ('sample','transitions')},indent=2))
