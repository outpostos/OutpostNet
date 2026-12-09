import pathlib,sys,subprocess,json,tarfile
r=pathlib.Path(sys.argv[1]);sys.path[:0]=[str(r/'source/tools/split'),str(r/'source/tools/batch'),str(r/'source/tools/hygiene')]
from fleet import NODES,parallel,ssh,write
units='range143-publisher range143-priority-server range143-peer-proxy range143-metadata-proxy range143-delivery range143-consumer'
parallel(lambda n:ssh(n,'sudo systemctl stop '+units+' || true'))
write(r/'evidence/fault-cleanup.json',parallel(lambda n:ssh(n,'sudo tc qdisc show dev enp1s0; sudo iptables -S')))
import rollback
rollback.rollback(r)
# Remove only this run's fixture paths, after all their owners have stopped.
parallel(lambda n:ssh(n,'sudo rm -rf /var/lib/range2/range143 /run/range143; sudo rm -f /tmp/range143-continuous.py /tmp/range143-peer-proxy.py /tmp/range143-egressload /tmp/net112-agent /tmp/net112-range-agent'))
for n in NODES:
 with tarfile.open(r/'private'/(n+'-baseline.tar.gz')) as archive:
  if 'opt/range1/bin/delivery-echo' not in archive.getnames():ssh(n,'sudo rm -f /opt/range1/bin/delivery-echo')
subprocess.run([sys.executable,str(r/'source/tools/batch/audit.py'),str(r)],check=True)
if '--no-probes' not in sys.argv:rollback.probes(r,'restoration-final')
write(r/'evidence/host-after-restore.json',dict(uptime=subprocess.getoutput('uptime'),memory=subprocess.getoutput('free -m'),disk=subprocess.getoutput('df -h /data')))
