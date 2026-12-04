package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"sort"
)

// BatchMember records the version required by D2; it carries no historical value.
type BatchMember struct {
	Key      string       `json:"key"`
	Version  StateVersion `json:"version"`
	ChangeID ChangeID     `json:"change_id"`
}

// Batch describes one single-writer commit. Every surviving member carries its
// manifest, so overwrites, key-ordered digest pages and GC cannot lose membership.
// ID is the first member's globally unique change identity. There is no ordering
// dependency between batches, including batches from the same writer.
type Batch struct {
	ID      ChangeID      `json:"id"`
	Members []BatchMember `json:"members"`
}

// BatchMutation is one unconditional local mutation. Duplicate keys are refused.
type BatchMutation struct {
	Key     string
	Value   []byte
	Deleted bool
}

// Change is one visible change. Batch is nil for an ordinary single-key write.
// Entries contains only this batch's surviving members; superseding versions
// are delivered with their own change, as required by ADR-0011 D2.
type Change struct {
	Batch   *Batch
	Entries []Entry
}

// BatchStore extends Store without breaking existing custom Store adapters.
type BatchStore interface {
	Store
	PutBatch(context.Context, []BatchMutation) ([]Entry, error)
	ObserveChanges(func(Change)) func()
}

const defaultMaxBatchBytes int64 = 16 << 20

var ErrBatchTooLarge = errors.New("state batch exceeds MaxBatchBytes")

func (s *storeCore) PutBatch(ctx context.Context, mutations []BatchMutation) ([]Entry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(mutations) == 0 {
		return nil, fmt.Errorf("state batch must not be empty")
	}
	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	entries := make([]Entry, 0, len(mutations))
	batch := &Batch{}
	seen := make(map[string]bool, len(mutations))
	for _, m := range mutations {
		if seen[m.Key] {
			return nil, fmt.Errorf("duplicate batch key %q", m.Key)
		}
		seen[m.Key] = true
		e := s.newLocalEntry(m.Key, Mutation{Value: m.Value, Deleted: m.Deleted})
		if err := s.policy.ValidateApply(e); err != nil {
			return nil, err
		}
		if len(entries) == 0 {
			batch.ID = e.ChangeID
		}
		batch.Members = append(batch.Members, BatchMember{Key: e.Key, Version: e.Version, ChangeID: e.ChangeID})
		entries = append(entries, e)
	}
	var size int64
	for i := range entries {
		entries[i].Batch = batch
		if err := s.checkEntrySize(entries[i]); err != nil {
			return nil, err
		}
		encoded, err := json.Marshal(entries[i])
		if err != nil {
			return nil, err
		}
		size += int64(len(encoded)) + 1
	}
	if size > s.maxBatchBytes {
		return nil, fmt.Errorf("%w: %d > %d", ErrBatchTooLarge, size, s.maxBatchBytes)
	}
	if s.batchHook != nil {
		if err := s.batchHook(entries); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	for _, e := range entries {
		s.setEntryLocked(e)
	}
	changes := s.publishLocked(entries)
	s.mu.Unlock()
	s.notifyChanges(changes)
	result := make([]Entry, len(entries))
	for i, e := range entries {
		result[i] = copyEntry(e)
	}
	return result, nil
}

func validateBatch(e Entry) error {
	if e.Batch == nil {
		return nil
	}
	b := e.Batch
	if len(b.Members) == 0 || b.ID != b.Members[0].ChangeID {
		return fmt.Errorf("invalid batch identity")
	}
	seen := make(map[string]bool, len(b.Members))
	found := false
	for _, m := range b.Members {
		if seen[m.Key] || m.Version.WriterNodeID != b.ID.OriginNodeID || m.ChangeID.OriginNodeID != b.ID.OriginNodeID {
			return fmt.Errorf("invalid single-writer batch manifest")
		}
		seen[m.Key] = true
		if err := NewHLCLWWPolicy().ValidateApply(Entry{Key: m.Key, Version: m.Version, ChangeID: m.ChangeID}); err != nil {
			return err
		}
		if m.Key == e.Key {
			found = m.Version == e.Version && m.ChangeID == e.ChangeID
		}
	}
	if !found {
		return fmt.Errorf("entry does not match its batch manifest")
	}
	return nil
}

func (s *storeCore) validateIncoming(e Entry) error {
	if err := s.policy.ValidateApply(e); err != nil {
		return err
	}
	if err := validateBatch(e); err != nil {
		return err
	}
	if e.Batch != nil {
		s.mu.RLock()
		old := s.batchManifests[e.Batch.ID]
		s.mu.RUnlock()
		if old != nil && !reflect.DeepEqual(old, e.Batch) {
			return fmt.Errorf("conflicting batch manifest")
		}
	}
	return nil
}

// publishLocked runs at every committed receive/purge. Completion consults
// received LWW versions, never an older published version. A replacement batch
// publishes only its own members when it completes; cycles of replacements do
// not impose a visibility-order dependency.
func (s *storeCore) publishLocked(received []Entry) []Change {
	var changes []Change
	for _, e := range received {
		if e.Batch == nil {
			s.setVisibleLocked(e)
			changes = append(changes, Change{Entries: []Entry{e}})
		} else if !s.completedBatches[e.Batch.ID] {
			s.pendingBatches[e.Batch.ID] = e.Batch
		}
	}
	ids := make([]ChangeID, 0, len(s.pendingBatches))
	for id := range s.pendingBatches {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		if ids[i].OriginNodeID != ids[j].OriginNodeID {
			return ids[i].OriginNodeID < ids[j].OriginNodeID
		}
		return ids[i].Counter < ids[j].Counter
	})
	for _, id := range ids {
		b := s.pendingBatches[id]
		complete := true
		for _, m := range b.Members {
			current, ok := s.entries[m.Key]
			expected := Entry{Key: m.Key, Version: m.Version, ChangeID: m.ChangeID}
			if ok {
				if NewHLCLWWPolicy().CompareEntries(current, expected) < 0 {
					complete = false
					break
				}
			} else if s.horizon.isZero() || m.Version.HLC.Compare(s.horizon) > 0 {
				complete = false
				break
			}
		}
		if !complete {
			continue
		}
		change := Change{Batch: b}
		// A fresh consumption position ensures a member received before a consumer's
		// cursor is still delivered when its batch finally completes. Replication
		// retains receipt positions, so page acknowledgements keep their old meaning.
		position := s.clock.Current()
		if len(received) == 0 {
			// Horizon adoption/collection can complete a batch without a receipt.
			position = s.clock.Next()
		}
		for _, m := range b.Members {
			e, ok := s.entries[m.Key]
			if ok && e.Batch != nil && e.Batch.ID == id {
				e.Position = position
				s.setVisibleLocked(e)
				change.Entries = append(change.Entries, e)
			}
		}
		// A collected absent member is terminally deleted. Defer removing an
		// older visible value until the whole batch completes.
		for _, m := range b.Members {
			if _, ok := s.entries[m.Key]; !ok {
				if old, exists := s.visible[m.Key]; exists {
					expected := Entry{Key: m.Key, Version: m.Version, ChangeID: m.ChangeID}
					if NewHLCLWWPolicy().CompareEntries(old, expected) <= 0 {
						s.removeVisibleLocked(m.Key)
						// The collected receipt predates this visible deletion.
						// Consumers that advanced meanwhile must take a snapshot.
						s.floor = maxUint64(s.floor, position)
						expected.Deleted = true
						expected.Batch = b
						expected.Position = position
						change.Entries = append(change.Entries, expected)
					}
				}
			}
		}
		if s.batchReferences[id] > 0 {
			s.completedBatches[id] = true
		}
		delete(s.pendingBatches, id)
		if s.batchReferences[id] == 0 {
			delete(s.batchManifests, id)
		}
		changes = append(changes, change)
	}
	return changes
}

func (s *storeCore) setVisibleLocked(e Entry) {
	s.retainBatchLocked(e.Batch)
	if old, ok := s.visible[e.Key]; ok {
		s.visibleByPosition.Delete(entryRef{old.Key, old.Position})
		s.releaseBatchLocked(old.Batch)
	}
	s.visible[e.Key] = e
	s.visibleByPosition.ReplaceOrInsert(entryRef{e.Key, e.Position})
}
func (s *storeCore) removeVisibleLocked(key string) {
	if old, ok := s.visible[key]; ok {
		s.visibleByPosition.Delete(entryRef{old.Key, old.Position})
		s.releaseBatchLocked(old.Batch)
		delete(s.visible, key)
	}
}

func (s *storeCore) visibleEntriesLocked(since uint64, limit int) []Entry {
	result := make([]Entry, 0)
	var last uint64
	s.visibleByPosition.AscendGreaterOrEqual(entryRef{position: since}, func(ref entryRef) bool {
		if ref.position <= since {
			return true
		}
		if limit > 0 && len(result) >= limit && ref.position != last {
			return false
		}
		result = append(result, copyEntry(s.visible[ref.key]))
		last = ref.position
		return true
	})
	return result
}

// ReplicationChangesSince returns durable received state, including hidden
// members. Consumer ChangesSince returns only published state.
func (s *storeCore) ReplicationChangesSince(ctx context.Context, since uint64, limit int) ([]Entry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.positionEntriesLocked(since, limit), nil
}
func replicationChanges(ctx context.Context, store Store, since uint64, limit int) ([]Entry, error) {
	if raw, ok := store.(interface {
		ReplicationChangesSince(context.Context, uint64, int) ([]Entry, error)
	}); ok {
		return raw.ReplicationChangesSince(ctx, since, limit)
	}
	return store.ChangesSince(ctx, since, limit)
}

func (s *storeCore) ObserveChanges(fn func(Change)) func() {
	if fn == nil {
		return func() {}
	}
	s.observersMu.Lock()
	s.nextObsID++
	id := s.nextObsID
	s.changeObservers[id] = fn
	s.observersMu.Unlock()
	return func() { s.observersMu.Lock(); delete(s.changeObservers, id); s.observersMu.Unlock() }
}
func (s *storeCore) notifyChanges(changes []Change) {
	for _, c := range changes {
		s.observersMu.RLock()
		observers := make([]func(Change), 0, len(s.changeObservers))
		for _, fn := range s.changeObservers {
			observers = append(observers, fn)
		}
		s.observersMu.RUnlock()
		for _, fn := range observers {
			func() {
				defer func() {
					if r := recover(); r != nil {
						slog.Warn("state: change observer panicked", "panic", r)
					}
				}()
				owned := Change{Batch: copyBatch(c.Batch), Entries: make([]Entry, len(c.Entries))}
				for i, e := range c.Entries {
					owned.Entries[i] = copyEntry(e)
				}
				fn(owned)
			}()
		}
		// The legacy single-entry observer is a compatibility adapter. Batch-aware
		// subscribers use ObserveChanges for one complete notification per batch.
		for _, e := range c.Entries {
			s.notify(e)
		}
	}
}
func copyBatch(b *Batch) *Batch {
	if b == nil {
		return nil
	}
	result := *b
	result.Members = append([]BatchMember(nil), b.Members...)
	return &result
}

func (s *storeCore) retainBatchLocked(b *Batch) {
	if b != nil {
		s.batchReferences[b.ID]++
		s.batchManifests[b.ID] = b
	}
}
func (s *storeCore) releaseBatchLocked(b *Batch) {
	if b != nil {
		s.batchReferences[b.ID]--
		if s.batchReferences[b.ID] == 0 {
			delete(s.batchReferences, b.ID)
			delete(s.completedBatches, b.ID)
			if s.pendingBatches[b.ID] == nil {
				delete(s.batchManifests, b.ID)
			}
		}
	}
}
