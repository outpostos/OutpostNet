import pathlib,subprocess,json,hashlib,concurrent.futures,os,sys
r=pathlib.Path(sys.argv[1]);src=r/'net-source';out=r/'test-bin'
env=dict(os.environ,PATH='/usr/local/go/bin:'+os.environ['PATH'],GOPRIVATE='github.com/outpostos',GOMAXPROCS='2')
for command in [['go','build','./...'],['go','vet','./...']]:
 subprocess.run(command,cwd=src,env=env,check=True)
raw=subprocess.check_output(['go','list','-f','{{.ImportPath}} {{.Dir}} {{if or .TestGoFiles .XTestGoFiles}}test{{end}}','./...'],cwd=src,env=env,text=True)
rows=[]
for i,line in enumerate(raw.splitlines()):
 parts=line.split()
 if len(parts)!=3:continue
 rows.append(dict(package=parts[0],directory=str(pathlib.Path(parts[1]).relative_to(src)),binary=f'p{i:02d}.test'))
def build(row):
 subprocess.run(['go','test','-c','-race','-o',str(out/row['binary']),row['package']],cwd=src,env=env,check=True)
 row['sha256']=hashlib.sha256((out/row['binary']).read_bytes()).hexdigest()
 print('compiled '+row['package'],flush=True)
with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:list(pool.map(build,rows))
(out/'manifest.json').write_text(json.dumps(rows,indent=2)+'\n')
subprocess.run(['tar','-czf',str(r/'test-bin.tgz'),'-C',str(out),'.'],check=True)
