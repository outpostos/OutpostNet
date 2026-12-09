import pathlib,sys,subprocess
r=pathlib.Path(sys.argv[1]);binary=sys.argv[2];sys.path.insert(0,str(r/'source/tools/split'))
from fleet import parallel,ssh,NODES,write
parallel(lambda n:ssh(n,'sudo systemctl stop range1-outpostnet-agent'))
for n in NODES:
 subprocess.run(['scp','-q',str(r/'bin'/binary),'ubuntu@'+NODES[n][0]+':/tmp/net112-agent'],check=True)
 ssh(n,'sudo install -m755 /tmp/net112-agent /opt/range1/bin/outpostnet-agent; sudo rm /tmp/net112-agent')
for n in ('node1','node3'):
 subprocess.run(['scp','-q',str(r/'bin/egressload-final'),'ubuntu@'+NODES[n][0]+':/tmp/range143-egressload'],check=True)
parallel(lambda n:ssh(n,'sudo systemctl start range1-outpostnet-agent'))
write(r/'evidence'/('installed-'+binary+'.json'),parallel(lambda n:ssh(n,'sudo sha256sum /opt/range1/bin/outpostnet-agent')))
