import gzip, hashlib, json, re
from collections import defaultdict
from pathlib import Path

def retain(src, dest, stem):
 raw=Path(src).read_bytes()
 dest=Path(dest);dest.mkdir(parents=True,exist_ok=True)
 outputs=defaultdict(str);failures=[];passed=[]
 for line in raw.decode().splitlines():
  try:r=json.loads(line)
  except ValueError:continue
  if r.get('Action')=='fail':failures.append({'package':r.get('Package'),'test':r.get('Test')})
  if r.get('Action')=='pass' and not r.get('Test'):passed.append(r.get('Package'))
  if 'Output' in r:outputs[(r.get('Package',''),r.get('Test',''))]+=r['Output']
 samples=[];shares={};completions={};violations=[];test_status={}
 for (pkg,test),output in outputs.items():
  for line in output.splitlines():
   if 'NET-3B-LAT sample ' in line:
    sample=json.loads(line.split('NET-3B-LAT sample ',1)[1]);sample['test']=test
    samples.append(sample)
    if sample['wall_ns'] > (500_000_000 if sample['class']=='P0' else 1_000_000_000):violations.append({k:sample[k] for k in ('test','class','producer','sequence','wall_ns','result')})
   if 'P1 backlogged share=' in line:
    m=re.search(r'P1=(\d+) total=(\d+)',line)
    if m:shares[test]=int(m[1])/int(m[2])
   if 'remote completions=[' in line:
    completions[test]=[int(x) for x in line.split('remote completions=[',1)[1].split(']',1)[0].split()]
 data=('\n'.join(json.dumps(s,separators=(',',':')) for s in samples)+'\n').encode()
 compressed=gzip.compress(data,mtime=0)
 (dest/(stem+'.samples.jsonl.gz')).write_bytes(compressed)
 # Preserve complete logs, sanitizing only machine-specific filesystem paths.
 clean=re.sub(rb'/Users/[^\s"\\]+',b'<local-path>',raw)
 clean=re.sub(rb'/(?:private/)?tmp/[^\s"\\]+',b'<test-path>',clean)
 (dest/(stem+'.tests.jsonl.gz')).write_bytes(gzip.compress(clean,mtime=0))
 summary={'sample_count':len(samples),'failures':failures,'passed_packages':len(passed),'latency_violations':violations,
 'P0_max_ms':max([s['wall_ns']/1e6 for s in samples if s['class']=='P0'],default=0),
 'P1_max_ms':max([s['wall_ns']/1e6 for s in samples if s['class']=='P1'],default=0),
 'shares':shares,'min_share_percent':min(shares.values(),default=0)*100,'completions':completions,
 'tests_jsonl_sha256':hashlib.sha256(raw).hexdigest(),'samples_file':stem+'.samples.jsonl.gz',
 'samples_gzip_sha256':hashlib.sha256(compressed).hexdigest(),
 'sanitized_log_file':stem+'.tests.jsonl.gz','sanitized_log_sha256':hashlib.sha256(clean).hexdigest()}
 return summary

if __name__=='__main__':
 import sys
 summary=retain(*sys.argv[1:4]);Path(sys.argv[2],sys.argv[3]+'.summary.json').write_text(json.dumps(summary,indent=2)+'\n')
 print({k:v for k,v in summary.items() if k not in ('latency_violations','failures','shares','completions')})
