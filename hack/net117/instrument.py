"""Apply identical test-only phase probes to archived baseline/candidate trees."""
from pathlib import Path

p = Path('pkg/state/memory_store.go')
s = p.read_text()
a = s.index('func (s *storeCore) apply(ctx ')
b = s.index('// CurrentPosition', a)
part = s[a:b]
part = part.replace('s.commitMu.Lock()', 'probe := net117Begin()\n\tdefer probe.end()\n\ts.commitMu.Lock()\n\tprobe.locked()', 1)
part = part.replace('s.setEntryLocked(entry)', 'indexStart := time.Now()\n\ts.setEntryLocked(entry)', 1)
part = part.replace('s.mu.Unlock()\n\ts.notifyChanges(changes)', 'probe.Index = time.Since(indexStart).Nanoseconds()\n\ts.mu.Unlock()\n\ts.notifyChanges(changes)', 1)
s = s[:a] + part + s[b:]
p.write_text(s)
p = Path('pkg/state/durable_store.go')
s = p.read_text()
a = s.index('func (s *DurableStore) appendRecord(')
b = s.index('// failAppend', a)
part = s[a:b].replace('data, err := json.Marshal(record)', 'encodeStart := time.Now()\n\tdata, err := json.Marshal(record)\n\tnet117Phase("encode", time.Since(encodeStart))')
part = part.replace('written, writeErr := s.logFile.Write(data)', 'writeStart := time.Now()\n\twritten, writeErr := s.logFile.Write(data)\n\tnet117Phase("write", time.Since(writeStart))')
part = part.replace('if err := s.logFile.Sync(); err != nil {', 'syncStart := time.Now()\n\tsyncErr := s.logFile.Sync()\n\tnet117Phase("fsync", time.Since(syncStart))\n\tif err := syncErr; err != nil {')
p.write_text(s[:a] + part + s[b:])
