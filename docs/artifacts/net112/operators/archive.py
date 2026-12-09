import pathlib,hashlib,json,tarfile,sys
root=pathlib.Path(sys.argv[1]);archive=pathlib.Path(sys.argv[2]);index=pathlib.Path(sys.argv[3]);archive.parent.mkdir(parents=True,exist_ok=True)
files=sorted(p for p in root.rglob('*') if p.is_file());members=[]
for p in files:
 if p.is_symlink():raise RuntimeError('symlink evidence')
 members.append(dict(path=str(p.relative_to(root)),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest()))
with tarfile.open(archive,'w:gz') as out:
 for p in files:out.add(p,arcname=str(p.relative_to(root)),recursive=False)
with tarfile.open(archive) as saved:
 for row in members:
  data=saved.extractfile(row['path']).read()
  assert len(data)==row['bytes'] and hashlib.sha256(data).hexdigest()==row['sha256']
result=dict(archive=str(archive),bytes=archive.stat().st_size,sha256=hashlib.sha256(archive.read_bytes()).hexdigest(),verified=True,members=members)
index.write_text(json.dumps(result,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items() if k!='members'}))
