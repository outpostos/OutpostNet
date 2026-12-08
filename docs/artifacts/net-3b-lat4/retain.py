import gzip, hashlib, importlib.util, json, re
from collections import Counter, defaultdict
from pathlib import Path

ROOT=Path.cwd()
DEST=ROOT/'docs/artifacts/net-3b-lat4'
DEST.mkdir(parents=True,exist_ok=True)
spec=importlib.util.spec_from_file_location('prior_retain', ROOT/'docs/artifacts/net-3b-lat2/retain.py')
prior=importlib.util.module_from_spec(spec);spec.loader.exec_module(prior)

def retain_file(src,name):
 raw=Path(src).read_bytes()
 clean=re.sub(rb'/Users/[^\s"\\]+',b'<local-path>',raw)
 clean=re.sub(rb'/root/[^\s"\\]+',b'<root-path>',clean)
 clean=re.sub(rb'/(?:private/)?tmp/[^\s"\\]+',b'<test-path>',clean)
 compressed=gzip.compress(clean,mtime=0)
 names=[]
 for i in range(0,len(compressed),1000000):
  fname=name+('.gz' if len(compressed)<=1000000 else f'.gz.part{i//1000000+1:02}')
  (DEST/fname).write_bytes(compressed[i:i+1000000]);names.append(fname)
 return dict(original_sha256=hashlib.sha256(raw).hexdigest(),sanitized_sha256=hashlib.sha256(clean).hexdigest(),gzip_sha256=hashlib.sha256(compressed).hexdigest(),files=names)

def stress_summary(src):
 counts=defaultdict(Counter);outputs=defaultdict(str)
 for line in Path(src).read_text().splitlines():
  try:e=json.loads(line)
  except ValueError:continue
  if e.get('Test'):counts[e['Test']][e['Action']]+=1
  if 'Output'in e:outputs[e.get('Test','')]+=e['Output']
 shares=[];waits=[]
 for output in outputs.values():
  for l in output.splitlines():
   m=re.search(r'P1=(\d+) total=(\d+) share=([0-9.]+)',l)
   if m:shares.append(dict(p1=int(m[1]),total=int(m[2])))
   for cumulative,maximum in re.findall(r'P1SubmittedIneligible:([^ ]+) P1SubmittedIneligibleMax:([^ }]+)',l):waits.append(dict(cumulative=cumulative,maximum=maximum))
 return dict(attempts={k:dict(v)for k,v in counts.items()},min_share_percent=min([100*s['p1']/s['total']for s in shares],default=0),share_assertions=len(shares),ineligible_wait_samples=len(waits),zero_failures=all(v['fail']==0 and v['run']==v['pass']==2000 for v in counts.values()))

if __name__=='__main__':
 import sys
 kind,src,stem=sys.argv[1:]
 if kind=='full':
  summary=prior.retain(src,DEST,stem)
  summary['retained_source']=retain_file(src,stem+'.complete')
 elif kind=='stress':
  summary=stress_summary(src);summary['retained_source']=retain_file(src,stem+'.complete')
 else:summary=retain_file(src,stem)
 (DEST/(stem+'.summary.json')).write_text(json.dumps(summary,indent=2)+'\n')
 print(json.dumps(summary,indent=2))
