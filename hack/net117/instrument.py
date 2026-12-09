"""Inject test-only probes into archived trees; never instrument product builds."""
from pathlib import Path

group = Path('pkg/state/durable_apply.go')
if group.exists():
    s = group.read_text().replace('import "context"', 'import ("context"; "time")')
    s = s.replace('ctx     context.Context', 'probe *net117Sample\n\tctx     context.Context')
    # gofmt alignment is not a stable anchor for the struct field.
    if 'probe *net117Sample' not in s:
        s = s.replace('type durableApply struct {', 'type durableApply struct {\n\tprobe *net117Sample')
    s = s.replace('request := &durableApply{', 'probe := net117Begin()\n\tdefer probe.end()\n\trequest := &durableApply{probe: probe,')
    s = s.replace('if independentApplyGroup(group) {', 'net117Active = nil\n\t\tfor _, r := range group { r.probe.Lock = time.Since(r.probe.start).Nanoseconds(); net117Active = append(net117Active, r.probe) }\n\t\tif independentApplyGroup(group) {')
    s = s.replace('r.applied, r.err = s.apply(', 'net117Active = []*net117Sample{r.probe}\n\t\t\tr.applied, r.err = s.apply(')
    s = s.replace('for _, entry := range accepted {\n\t\ts.setEntryLocked(entry)', 'indexStart := time.Now()\n\tfor _, entry := range accepted {\n\t\ts.setEntryLocked(entry)')
    s = s.replace('s.storeCore.mu.Unlock()\n\ts.notifyChanges(changes)', 'net117Phase("index", time.Since(indexStart))\n\ts.storeCore.mu.Unlock()\n\ts.notifyChanges(changes)')
    group.write_text(s)
    p = Path('pkg/state/memory_store.go')
    s = p.read_text()
    a = s.index('func (s *storeCore) apply(ctx ')
    b = s.index('// prepareApply', a)
    part = s[a:b].replace('s.setEntryLocked(entry)', 'indexStart := time.Now()\n\ts.setEntryLocked(entry)', 1)
    part = part.replace('s.mu.Unlock()\n\ts.notifyChanges(changes)', 'net117Phase("index", time.Since(indexStart))\n\ts.mu.Unlock()\n\ts.notifyChanges(changes)', 1)
    p.write_text(s[:a] + part + s[b:])
else:
    p = Path('pkg/state/memory_store.go')
    s = p.read_text()
    a = s.index('func (s *storeCore) apply(ctx ')
    b = s.index('// CurrentPosition', a)
    part = s[a:b]
    part = part.replace('s.commitMu.Lock()', 'probe := net117Begin()\n\tdefer probe.end()\n\ts.commitMu.Lock()\n\tprobe.locked()', 1)
    part = part.replace('s.setEntryLocked(entry)', 'indexStart := time.Now()\n\ts.setEntryLocked(entry)', 1)
    part = part.replace('s.mu.Unlock()\n\ts.notifyChanges(changes)', 'net117Phase("index", time.Since(indexStart))\n\ts.mu.Unlock()\n\ts.notifyChanges(changes)', 1)
    p.write_text(s[:a] + part + s[b:])
p = Path('pkg/state/durable_store.go')
s = p.read_text()
a = s.index('func (s *DurableStore) appendRecord(')
b = s.index('// failAppend', a)
part = s[a:b].replace('data, err := json.Marshal(record)', 'encodeStart := time.Now()\n\tdata, err := json.Marshal(record)\n\tnet117Phase("encode", time.Since(encodeStart))')
part = part.replace('written, writeErr := s.logFile.Write(data)', 'writeStart := time.Now()\n\twritten, writeErr := s.logFile.Write(data)\n\tnet117Phase("write", time.Since(writeStart))')
part = part.replace('if err := s.logFile.Sync(); err != nil {', 'syncStart := time.Now()\n\tsyncErr := s.logFile.Sync()\n\tnet117Phase("fsync", time.Since(syncStart))\n\tif err := syncErr; err != nil {')
p.write_text(s[:a] + part + s[b:])
