import pathlib,subprocess,os,json,time,sys,threading
root=pathlib.Path(sys.argv[1]);mode=sys.argv[2];out=root/('results-'+mode);out.mkdir()
env=dict(os.environ,PATH=os.environ['PATH']+':/usr/sbin',OUTPOSTNET_TEST_TRANSPORT=mode,TMPDIR='/tmp',GOMAXPROCS='2')
start=time.time();samples=[];stop=threading.Event()
def sample():
 while not stop.wait(5):samples.append(dict(time=time.time(),load=os.getloadavg(),cpu=pathlib.Path('/proc/stat').read_text().splitlines()[0],memory=subprocess.getoutput('free -m')))
thread=threading.Thread(target=sample);thread.start();rows=[]
try:
 for row in json.loads((root/'test-bin/manifest.json').read_text()):
  now=time.time();package=row['package'];log=out/(row['binary']+'.txt');childenv=dict(env)
  if package.endswith('/internal/chrony'):childenv['OUTPOSTNET_CHRONY_TEST']='1'
  with log.open('w') as f:
   try:code=subprocess.run([str(root/'test-bin'/row['binary']),'-test.v','-test.count=1','-test.timeout=10m'],cwd=root/'source'/row['directory'],env=childenv,stdout=f,stderr=subprocess.STDOUT,timeout=620).returncode
   except subprocess.TimeoutExpired:code=124
  rows.append(dict(package=package,exit_code=code,started=now,seconds=time.time()-now,log=log.name))
  (out/'summary.json').write_text(json.dumps(rows,indent=2)+'\n')
  print(mode,package,code,flush=True)
finally:
 stop.set();thread.join();(out/'health.json').write_text(json.dumps(dict(started=start,ended=time.time(),nproc=os.cpu_count(),samples=samples),indent=2)+'\n')
sys.exit(1 if any(x['exit_code'] for x in rows) else 0)
