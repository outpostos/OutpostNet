package state

import (
	"context"
	"fmt"
	"strings"
)

// ImportMutation is a local migration member with its exact original HLC.
// Keys must be distinct within an imported batch.
type ImportMutation struct {
	Key     string
	Value   []byte
	Deleted bool
	HLC     Timestamp
}

var _ BatchStore = (*MemoryStore)(nil)
var _ BatchStore = (*DurableStore)(nil)

// ImportLocal authors a value or tombstone (including its payload) as this node
// with the exact original HLC and a fresh ChangeID. Normal validation, local size,
// clock safety and GC admission rules apply. It returns the winning entry if an
// existing version is newer, or a zero entry for an already-collected tombstone.
// Durable stores sync the import before visibility. Later local writes advance
// beyond the imported HLC, including after recovery.
func (s *storeCore) ImportLocal(ctx context.Context, key string, mutation Mutation, original Timestamp) (Entry, error) {
	if err := ctx.Err(); err != nil {
		return Entry{}, err
	}
	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	entry, err := s.newImportEntry(key, mutation, original)
	if err != nil {
		return Entry{}, err
	}
	s.mu.RLock()
	existing, found := s.entries[key]
	if found && s.policy.CompareEntries(entry, existing) <= 0 {
		s.mu.RUnlock()
		return copyEntry(existing), nil
	}
	if !found && s.beyondHorizonLocked(entry) {
		horizon := s.horizon
		s.mu.RUnlock()
		if entry.Deleted {
			return Entry{}, nil
		}
		return Entry{}, &BeyondGCHorizonError{Key: key, EntryHLC: original, Horizon: horizon}
	}
	s.mu.RUnlock()
	if s.batchHook != nil {
		if err := s.batchHook([]Entry{entry}); err != nil {
			return Entry{}, err
		}
	}
	s.mu.Lock()
	s.setEntryLocked(entry)
	changes := s.publishLocked([]Entry{entry})
	s.mu.Unlock()
	s.notifyChanges(changes)
	return copyEntry(entry), nil
}

// Caller holds commitMu, so identity allocation, clock receipt and commit are
// serialized with all other local writes, incoming applies and compaction.
func (s *storeCore) newImportEntry(key string, mutation Mutation, original Timestamp) (Entry, error) {
	if strings.HasPrefix(key, batchRecordPrefix) {
		return Entry{}, fmt.Errorf("reserved batch record key")
	}
	entry := s.newLocalEntry(key, mutation)
	entry.Version.HLC = original
	if err := s.policy.ValidateApply(entry); err != nil {
		return Entry{}, err
	}
	if err := s.checkEntrySize(entry); err != nil {
		return Entry{}, err
	}
	if _, err := s.hlc.Update(original); err != nil {
		s.observeClockEntry(entry, true)
		return Entry{}, fmt.Errorf("reject imported HLC for key %q: %w", key, err)
	}
	s.observeClockEntry(entry, false)
	return entry, nil
}

// ImportLocalBatch imports a nonempty single-writer group atomically, preserving
// each member's original timestamp. It uses the ordinary batch manifest and
// ADR-0011 D1/D2 completion rules, including independently superseded members.
// All members must pass admission before anything is committed. Results are the
// authored candidates; a newer existing version remains the winner for its key.
func (s *storeCore) ImportLocalBatch(ctx context.Context, mutations []ImportMutation) ([]Entry, error) {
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
		e, err := s.newImportEntry(m.Key, Mutation{Value: m.Value, Deleted: m.Deleted}, m.HLC)
		if err != nil {
			return nil, err
		}
		if len(entries) == 0 {
			batch.ID = e.ChangeID
		}
		batch.Members = append(batch.Members, BatchMember{Key: e.Key, Version: e.Version, ChangeID: e.ChangeID})
		entries = append(entries, e)
	}
	return s.commitLocalBatch(entries, batch, true)
}
