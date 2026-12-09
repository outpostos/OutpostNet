package state

import "context"

// A group is bounded by records, with no intentional collection delay. Arrivals
// waiting behind a commit join the next group; no background idle worker stays.
const durableApplyGroupLimit = 64

type durableApply struct {
	ctx     context.Context
	entry   Entry
	done    chan struct{}
	applied bool
	err     error
}

func (s *DurableStore) groupApply(ctx context.Context, incoming Entry) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	request := &durableApply{ctx: ctx, entry: incoming, done: make(chan struct{})}
	s.applyMu.Lock()
	s.applyQueue = append(s.applyQueue, request)
	if !s.applyRunning {
		s.applyRunning = true
		go s.runApplyGroups()
	}
	s.applyMu.Unlock()
	// Cancellation after admission does not report an ambiguous false failure:
	// wait for this request's actual durability decision, as ordinary Apply does.
	<-request.done
	return request.applied, request.err
}

func (s *DurableStore) runApplyGroups() {
	for {
		// Acquire the mutation lock before draining, so calls arriving behind a
		// local write, resync or earlier fsync can share the next durability point.
		s.commitMu.Lock()
		s.applyMu.Lock()
		count := min(len(s.applyQueue), durableApplyGroupLimit)
		group := append([]*durableApply(nil), s.applyQueue[:count]...)
		clear(s.applyQueue[:count])
		s.applyQueue = s.applyQueue[count:]
		if count == 0 {
			s.applyQueue = nil
			s.applyRunning = false
			s.applyMu.Unlock()
			s.commitMu.Unlock()
			return
		}
		s.applyMu.Unlock()
		if independentApplyGroup(group) {
			s.commitApplyGroup(group)
			s.commitMu.Unlock()
		} else {
			// A repeated key or manifest/member validation dependency needs the
			// existing ordered Apply path. Keep its per-entry decisions and errors.
			s.commitMu.Unlock()
			for _, r := range group {
				r.applied, r.err = s.apply(r.ctx, r.entry, s.appendEntry)
			}
		}
		for _, r := range group {
			close(r.done)
		}
	}
}

// Only independent keys with compatible references can be prepared against
// the same confirmed state. Manifest and full-list adapters keep their existing
// sequential path, including validation of receipts received just before them.
func independentApplyGroup(group []*durableApply) bool {
	keys := make(map[string]bool, len(group))
	refs := make(map[ChangeID]*Batch)
	for _, r := range group {
		e := r.entry
		if keys[e.Key] || e.Manifest != nil || (e.Batch != nil && len(e.Batch.Members) > 0) {
			return false
		}
		keys[e.Key] = true
		if e.Batch != nil {
			if b := refs[e.Batch.ID]; b != nil && !sameBatchRef(b, e.Batch) {
				return false
			}
			refs[e.Batch.ID] = e.Batch
		}
	}
	return true
}

// Caller holds commitMu. Preparation changes only monotonic clocks/status;
// all receipts, indexes, visibility and notifications wait for the shared sync.
func (s *DurableStore) commitApplyGroup(group []*durableApply) {
	accepted := make([]Entry, 0, len(group))
	owners := make([]*durableApply, 0, len(group))
	for _, r := range group {
		if r.err = r.ctx.Err(); r.err != nil {
			continue
		}
		entry, ok, err := s.prepareApply(r.entry)
		r.err = err
		if err == nil && ok {
			accepted = append(accepted, entry)
			owners = append(owners, r)
		}
	}
	if len(accepted) == 0 {
		return
	}
	// Keep receipt cursor reservation, durability and installation under the
	// visibility lock. A consumer must not checkpoint a reserved position after
	// reading an empty page while that position's record is still syncing.
	s.storeCore.mu.Lock()
	for i := range accepted {
		accepted[i].Position = s.clock.Merge(maxUint64(accepted[i].Position, accepted[i].ChangeID.Counter))
	}
	// Keep single-record Apply's existing log type and fault-injection surface.
	var err error
	if len(accepted) == 1 {
		err = s.appendEntry(accepted[0])
	} else {
		err = s.appendBatch(accepted)
	}
	if err != nil {
		s.storeCore.mu.Unlock()
		for _, r := range owners {
			r.err = err
		}
		return
	}
	for _, entry := range accepted {
		s.setEntryLocked(entry)
	}
	changes := s.publishLocked(accepted)
	s.storeCore.mu.Unlock()
	s.notifyChanges(changes)
	for _, r := range owners {
		r.applied = true
	}
}
