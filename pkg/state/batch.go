package state

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
)

// BatchMember records the version required by D2; it carries no historical value.
type BatchMember struct {
	Key      string       `json:"key"`
	Version  StateVersion `json:"version"`
	ChangeID ChangeID     `json:"change_id"`
}

// Batch describes one single-writer commit. Entry encodings carry a fixed-size
// reference; a separate internal record carries Members exactly once.
// ID is the first member's globally unique change identity. There is no ordering
// dependency between batches, including batches from the same writer.
type Batch struct {
	ID        ChangeID  `json:"id"`
	Count     int       `json:"count"`
	Hash      string    `json:"hash"`
	RecordID  ChangeID  `json:"record_id"`
	RecordHLC Timestamp `json:"record_hlc"`
	// Members is populated in PutBatch results and Change.Batch. Encoded member
	// entries carry only the reference; replication also carries the record.
	Members []BatchMember `json:"members,omitempty"`
}

// Internal manifest keys participate in the existing replication/GC indexes.
const batchRecordPrefix = "\x00outpost/batch/"

func batchRecordKey(id ChangeID) string {
	raw, _ := json.Marshal(id)
	return batchRecordPrefix + base64.RawURLEncoding.EncodeToString(raw)
}
func batchHash(members []BatchMember) string {
	raw, _ := json.Marshal(members)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
func batchRef(b *Batch) *Batch {
	if b == nil {
		return nil
	}
	ref := *b
	ref.Members = nil
	return &ref
}
func manifestEntry(b *Batch) Entry {
	return Entry{Key: batchRecordKey(b.ID), Deleted: true, Version: StateVersion{WriterNodeID: b.ID.OriginNodeID, HLC: b.RecordHLC}, ChangeID: b.RecordID, Manifest: (*BatchManifest)(copyBatch(b))}
}

// BatchManifest is the full record encoding. Member references use Batch's
// compact encoding; a distinct defined type keeps this list on the record.
type BatchManifest Batch

func (b Batch) MarshalJSON() ([]byte, error) {
	type reference Batch
	ref := reference(b)
	ref.Members = nil
	return json.Marshal(ref)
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

// BatchStore extends Store with atomic single-writer commits and notifications.
type BatchStore interface {
	Store
	PutBatch(context.Context, []BatchMutation) ([]Entry, error)
	ImportLocalBatch(context.Context, []ImportMutation) ([]Entry, error)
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
		if strings.HasPrefix(m.Key, batchRecordPrefix) {
			return nil, fmt.Errorf("reserved batch record key")
		}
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
	return s.commitLocalBatch(entries, batch, false)
}

// Caller holds commitMu. Imported members retain their historical LWW ordering;
// ordinary PutBatch members are fresh unconditional local writes.
func (s *storeCore) commitLocalBatch(entries []Entry, batch *Batch, imported bool) ([]Entry, error) {
	record := s.newLocalEntry(batchRecordKey(batch.ID), Mutation{Deleted: true})
	batch.Count = len(batch.Members)
	batch.Hash = batchHash(batch.Members)
	batch.RecordID = record.ChangeID
	batch.RecordHLC = record.Version.HLC
	record.Manifest = (*BatchManifest)(batch)
	var size int64
	all := append(append([]Entry(nil), entries...), record)
	for i := range all {
		if all[i].Manifest == nil {
			all[i].Batch = batch
		}
		if err := s.checkEntrySize(all[i]); err != nil {
			return nil, err
		}
		encoded, err := json.Marshal(all[i])
		if err != nil {
			return nil, err
		}
		size += int64(len(encoded)) + 1
	}
	if size > s.maxBatchBytes {
		return nil, fmt.Errorf("%w: %d > %d", ErrBatchTooLarge, size, s.maxBatchBytes)
	}
	accepted := all
	if imported {
		accepted = make([]Entry, 0, len(all))
		s.mu.RLock()
		for _, e := range all {
			existing, found := s.entries[e.Key]
			if found && s.policy.CompareEntries(e, existing) <= 0 {
				continue
			}
			if !found && s.beyondHorizonLocked(e) {
				if e.Deleted {
					continue
				}
				horizon := s.horizon
				s.mu.RUnlock()
				return nil, &BeyondGCHorizonError{Key: e.Key, EntryHLC: e.Version.HLC, Horizon: horizon}
			}
			accepted = append(accepted, e)
		}
		s.mu.RUnlock()
	}
	if s.batchHook != nil {
		if err := s.batchHook(accepted); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	for _, e := range accepted {
		s.setEntryLocked(e)
	}
	changes := s.publishLocked(all)
	s.mu.Unlock()
	s.notifyChanges(changes)
	result := make([]Entry, len(entries))
	// One caller-owned manifest preserves local Apply convenience without N
	// private copies of the same list or aliases into store state.
	ownedBatch := copyBatch(batch)
	for i, e := range entries {
		result[i] = copyEntry(e)
		result[i].Batch = ownedBatch
	}
	return result, nil
}

func validateBatch(e Entry) error {
	b := e.Batch
	if e.Manifest != nil {
		if b != nil || !e.Deleted || e.Key != batchRecordKey(e.Manifest.ID) || e.ChangeID != e.Manifest.RecordID || e.Version != (StateVersion{WriterNodeID: e.Manifest.ID.OriginNodeID, HLC: e.Manifest.RecordHLC}) {
			return fmt.Errorf("invalid batch record")
		}
		b = (*Batch)(e.Manifest)
	} else if strings.HasPrefix(e.Key, batchRecordPrefix) {
		return fmt.Errorf("reserved batch record key")
	}
	if b == nil {
		return nil
	}
	if b.Count <= 0 || len(b.Hash) != 64 || b.ID.OriginNodeID == "" || b.ID.Counter == 0 || b.RecordID.OriginNodeID != b.ID.OriginNodeID || b.RecordID.Counter <= b.ID.Counter {
		return fmt.Errorf("invalid batch identity")
	}
	if _, err := hex.DecodeString(b.Hash); err != nil {
		return fmt.Errorf("invalid manifest hash")
	}
	if e.Batch != nil && (e.Version.WriterNodeID != b.ID.OriginNodeID || e.ChangeID.OriginNodeID != b.ID.OriginNodeID || e.ChangeID.Counter < b.ID.Counter || e.ChangeID.Counter >= b.RecordID.Counter || e.Version.HLC.Compare(b.RecordHLC) > 0) {
		return fmt.Errorf("entry does not match batch reference")
	}
	if len(b.Members) == 0 {
		if e.Manifest != nil {
			return fmt.Errorf("missing manifest")
		}
		return nil
	}
	if len(b.Members) != b.Count || b.ID != b.Members[0].ChangeID || batchHash(b.Members) != b.Hash {
		return fmt.Errorf("invalid batch manifest")
	}
	seen := make(map[string]bool, len(b.Members))
	found := e.Manifest != nil
	for _, m := range b.Members {
		if seen[m.Key] || strings.HasPrefix(m.Key, batchRecordPrefix) || m.Version.WriterNodeID != b.ID.OriginNodeID || m.ChangeID.OriginNodeID != b.ID.OriginNodeID || m.ChangeID.Counter < b.ID.Counter || m.ChangeID.Counter >= b.RecordID.Counter || m.Version.HLC.Compare(b.RecordHLC) > 0 {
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

// Derived receipt/member indexes are updated with the received map, including
// recovery and purge. They never decide completion, GC or publication.
func indexBatchMembers(b *Batch) map[string]BatchMember {
	members := make(map[string]BatchMember, len(b.Members))
	for _, m := range b.Members {
		members[m.Key] = m
	}
	return members
}
func sameBatchRef(a, b *Batch) bool {
	return a.ID == b.ID && a.Count == b.Count && a.Hash == b.Hash && a.RecordID == b.RecordID && a.RecordHLC == b.RecordHLC
}
func validateBatchMember(e Entry, b *Batch, members map[string]BatchMember) error {
	m, ok := members[e.Key]
	if !ok || !sameBatchRef(e.Batch, b) || m.Version != e.Version || m.ChangeID != e.ChangeID {
		return fmt.Errorf("entry does not match its batch manifest")
	}
	return nil
}
func (s *storeCore) removeBatchReceiptLocked(e Entry) {
	if e.Batch != nil {
		keys := s.batchReceipts[e.Batch.ID]
		delete(keys, e.Key)
		if len(keys) == 0 {
			delete(s.batchReceipts, e.Batch.ID)
		}
	}
}
func (s *storeCore) validateIncoming(e Entry) error {
	if err := s.policy.ValidateApply(e); err != nil {
		return err
	}
	if err := validateBatch(e); err != nil {
		return err
	}
	b := e.Batch
	if e.Manifest != nil {
		b = (*Batch)(e.Manifest)
	}
	if b == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	old := s.batchManifests[b.ID]
	if old != nil && !sameBatchRef(old, b) {
		return fmt.Errorf("conflicting batch manifest")
	}
	if e.Manifest != nil {
		members := indexBatchMembers(b)
		// Visit this batch's receipts only, including unknown/malicious keys that
		// are not in the incoming manifest. Overwritten receipts have left the index.
		for key := range s.batchReceipts[b.ID] {
			if err := validateBatchMember(s.entries[key], b, members); err != nil {
				return err
			}
		}
	}
	if old != nil && e.Batch != nil && len(old.Members) > 0 {
		if err := validateBatchMember(e, old, s.manifestMembers[b.ID]); err != nil {
			return err
		}
	}
	return nil
}

// publishLocked resolves the transitive closure of received superseding batches.
// The entire closure shares one visibility boundary and consumption position.
func (s *storeCore) publishLocked(received []Entry) []Change {
	var changes []Change
	for _, e := range received {
		if e.Manifest != nil {
			continue
		}
		if e.Batch == nil {
			s.setVisibleLocked(e)
			changes = append(changes, Change{Entries: []Entry{e}})
		} else if !s.completedBatches[e.Batch.ID] {
			s.pendingBatches[e.Batch.ID] = s.knownBatchLocked(e.Batch)
		}
	}
	// A final guarded horizon may retire an orphan reference after snapshot
	// reconciliation removed its last receipt. It never invents missing members.
	for id, b := range s.pendingBatches {
		if !s.hasBatchRecordLocked(id) && s.batchReferences[id] == 0 && !s.horizon.isZero() && b.RecordHLC.Compare(s.horizon) <= 0 {
			delete(s.pendingBatches, id)
			delete(s.batchManifests, id)
			delete(s.manifestMembers, id)
			delete(s.completedBatches, id)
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
	var publicationPosition uint64
	for _, root := range ids {
		if s.pendingBatches[root] == nil {
			continue
		}
		closure := make(map[ChangeID]bool)
		var ready func(ChangeID) bool
		ready = func(id ChangeID) bool {
			if s.completedBatches[id] || closure[id] {
				return true
			}
			b := s.knownBatchLocked(s.pendingBatches[id])
			if b == nil || len(b.Members) == 0 {
				return false
			}
			closure[id] = true
			for _, m := range b.Members {
				current, ok := s.entries[m.Key]
				expected := Entry{Key: m.Key, Version: m.Version, ChangeID: m.ChangeID}
				if !ok {
					if s.horizon.isZero() || m.Version.HLC.Compare(s.horizon) > 0 {
						return false
					}
					continue
				}
				if NewHLCLWWPolicy().CompareEntries(current, expected) < 0 {
					return false
				}
				if current.Batch != nil && current.Batch.ID != id && !ready(current.Batch.ID) {
					return false
				}
			}
			return true
		}
		if !ready(root) {
			continue
		}
		if publicationPosition == 0 {
			publicationPosition = s.clock.Current()
			if len(received) == 0 {
				publicationPosition = s.clock.Next()
			}
		}
		position := publicationPosition
		for _, id := range ids {
			if !closure[id] {
				continue
			}
			b := s.knownBatchLocked(s.pendingBatches[id])
			change := Change{Batch: b}
			// A fresh consumption position ensures a member received before a consumer's
			// cursor is still delivered when its batch finally completes. Replication
			// retains receipt positions, so page acknowledgements keep their old meaning.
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
			if s.batchReferences[id] > 0 || s.hasBatchRecordLocked(id) {
				s.completedBatches[id] = true
			}
			delete(s.pendingBatches, id)
			if s.batchReferences[id] == 0 && !s.hasBatchRecordLocked(id) {
				delete(s.batchManifests, id)
				delete(s.manifestMembers, id)
			}
			changes = append(changes, change)
		}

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
		if s.batchManifests[b.ID] == nil {
			s.batchManifests[b.ID] = b
		}
	}
}
func (s *storeCore) releaseBatchLocked(b *Batch) {
	if b != nil {
		s.batchReferences[b.ID]--
		if s.batchReferences[b.ID] == 0 {
			delete(s.batchReferences, b.ID)
			if !s.hasBatchRecordLocked(b.ID) {
				delete(s.completedBatches, b.ID)
			}
			if s.pendingBatches[b.ID] == nil && !s.hasBatchRecordLocked(b.ID) {
				delete(s.batchManifests, b.ID)
				delete(s.manifestMembers, b.ID)
			}
		}
	}
}

func (s *storeCore) hasBatchRecordLocked(id ChangeID) bool {
	_, ok := s.entries[batchRecordKey(id)]
	return ok
}
func (s *storeCore) knownBatchLocked(b *Batch) *Batch {
	if b != nil {
		if full := s.batchManifests[b.ID]; full != nil {
			return full
		}
	}
	return b
}

// An absent manifest covered by our own committed horizon is terminally gone.
// Reject even when the member key exists; otherwise an old ref could overwrite
// that key and wait forever for a record admission can no longer accept.
func (s *storeCore) missingManifestBeyondHorizonLocked(e Entry) bool {
	return e.Batch != nil && !s.hasBatchRecordLocked(e.Batch.ID) && !s.horizon.isZero() && e.Batch.RecordHLC.Compare(s.horizon) <= 0
}
