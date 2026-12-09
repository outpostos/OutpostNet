package state

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

const durableFormatVersion = 1

const (
	durableManifestFile = "manifest.json"
	durableLogFile      = "state.log"
	durableLockFile     = "store.lock"
	// durableCompactTmpFile is the compaction output before it is renamed over
	// durableLogFile. It is never trusted on open.
	durableCompactTmpFile = "state.log.compact"

	durableRecordEntry        = "entry"
	durableRecordPeerProgress = "peer_progress"
	// durableRecordPurge commits a tombstone GC pass or a resync purge.
	durableRecordPurge = "purge"
	// durableRecordBatch commits the accepted entries of one resync snapshot page
	// together: one record, one fsync.
	durableRecordBatch = "batch"
	// durableRecordSnapshot is the first record of a compacted log. It restores
	// counters, HLC, horizon and floor that collected entries no longer carry.
	durableRecordSnapshot = "snapshot"
)

// Compaction steps, in order. compactionHook runs before each step; an error
// returned for a step is treated as that step failing.
const (
	compactStepWriteTmp = "write-temp"
	compactStepSyncTmp  = "sync-temp"
	compactStepRename   = "rename"
	compactStepSyncDir  = "sync-dir"
	compactStepReopen   = "reopen"
)

var (
	// ErrDurableStoreLocked reports that another process or store instance
	// already holds the directory lock.
	ErrDurableStoreLocked = errors.New("state durable store is already open")
	// ErrDurableLogTruncated reports an incomplete (non-newline-terminated) tail
	// record in the durable log. Recovery repairs such a tail by truncating it,
	// because a record without its terminator was never confirmed. This error is
	// returned only when that repair itself fails, in which case opening refuses
	// rather than serving a directory with ambiguous bytes.
	ErrDurableLogTruncated = errors.New("state durable log has an incomplete tail record")
	// ErrDurableStoreUnwritable reports that an append failed and the log could not
	// be rolled back to its pre-append offset. The store is fail-closed: every
	// following mutating call returns this error and no further byte is written.
	ErrDurableStoreUnwritable = errors.New("state durable store is permanently unwritable")
)

// durableLog is the log file surface a DurableStore depends on. It exists so
// tests can inject failures into the real Read/Write/Sync/Truncate path instead
// of short-circuiting before persistence.
type durableLog interface {
	Read(data []byte) (int, error)
	Write(data []byte) (int, error)
	Sync() error
	Truncate(size int64) error
	Seek(offset int64, whence int) (int64, error)
	Close() error
}

// DurableStoreConfig configures a file-backed state replica.
type DurableStoreConfig struct {
	Dir    string
	NodeID string
	Policy MergePolicy
	// MaxEntryBytes bounds a local entry's JSON encoding (default 512 KiB).
	// Remote Apply and recovery preserve larger legacy entries.
	MaxEntryBytes int64
	MaxBatchBytes int64
	PhysicalClock PhysicalClock
	// TimeReference supplies HLC, admission/horizon guards and conservative retention.
	// Configure it instead of PhysicalClock; share one reference across host stores.
	TimeReference *TimeReference
	// TombstoneRetention enables tombstone GC; see MemoryStoreConfig. Zero (the
	// default) keeps every tombstone.
	TombstoneRetention time.Duration
	// CompactionMinRecords enables CompactIfNeeded (and compaction from
	// GossipEngine.Run): the log is compacted once it holds at least this many
	// records and at least twice as many as a fresh snapshot would. Zero (the
	// default) never compacts automatically; Compact is always available.
	CompactionMinRecords int

	// preAppendHook runs before a record is marshalled or written. It models a
	// refusal to persist, not a disk failure: no byte reaches the log and the
	// store stays writable. Tests that must prove write-failure semantics inject
	// failures through wrapLog on the real Write/Sync path instead.
	preAppendHook func(durableRecord) error

	// wrapLog decorates the opened log file. Tests use it to fail real
	// Write/Sync/Truncate calls.
	wrapLog func(durableLog) durableLog

	// compactionHook runs before each compaction step (compactStep*). Tests use it
	// to inject step failures and to capture crash images of the directory.
	compactionHook       func(step string) error
	wrapResyncArchive    func(durableLog) durableLog
	syncResyncArchiveDir func(string) error
}

// DurableStore is a file-backed Store. Each accepted local or remote state
// change is appended and synced before it becomes visible or observers run.
type DurableStore struct {
	*storeCore

	dir          string
	logFile      durableLog
	lockFile     *os.File
	peerProgress map[string]uint64
	// peerRefused tracks unresolved refusals in the same records as progress.
	peerRefused map[string][]refusedPosition
	// peerNodes maps an address to the node that answered its latest push.
	// Both maps are guarded by mu, like peerProgress.
	peerNodes     map[string]string
	preAppendHook func(durableRecord) error
	wrapLog       func(durableLog) durableLog

	compactionHook       func(step string) error
	compactionMinRecords int

	applyMu      sync.Mutex
	applyQueue   []*durableApply
	applyRunning bool

	mu      sync.Mutex
	nextSeq uint64
	// logOffset is the end of the last confirmed record. It is authoritative for
	// appends and rollback because the log is opened with O_APPEND.
	logOffset uint64
	// logRecords counts the confirmed records in the log, for CompactIfNeeded.
	logRecords int
	closed     bool
	// permanentErr is sticky. It is set when an append failed and could not be
	// rolled back, which means the log may contain ambiguous bytes.
	permanentErr error
}

// DurableStore implements Store and persists gossip progress.
var (
	_ Store             = (*DurableStore)(nil)
	_ PeerProgressStore = (*DurableStore)(nil)
)

type durableManifest struct {
	FormatVersion        int    `json:"format_version"`
	NodeID               string `json:"node_id"`
	PolicyID             string `json:"policy_id"`
	ClockRecoveryVersion int    `json:"clock_recovery_version,omitempty"`
}

type durableRecord struct {
	Resync        *ResyncStatus       `json:"resync,omitempty"`
	FormatVersion int                 `json:"format_version"`
	Sequence      uint64              `json:"sequence"`
	Type          string              `json:"type"`
	Pending       []*BatchManifest    `json:"pending,omitempty"`
	Visible       []durableBatchEntry `json:"visible,omitempty"`
	Completed     []ChangeID          `json:"completed,omitempty"`
	Entry         *Entry              `json:"entry,omitempty"`
	// Batch holds the entries of a batch record with their local positions.
	Batch    []durableBatchEntry `json:"batch,omitempty"`
	Peer     string              `json:"peer,omitempty"`
	Position uint64              `json:"position,omitempty"`
	// PeerNodeID is the node ID that answered at Peer (peer_progress records).
	PeerNodeID string             `json:"peer_node_id,omitempty"`
	Refused    *[]refusedPosition `json:"refused_positions,omitempty"`
	// Purge fields: the horizon and floor after the purge and the exact entry
	// identities it removed.
	Horizon *Timestamp     `json:"horizon,omitempty"`
	Floor   uint64         `json:"floor,omitempty"`
	Removed []removedEntry `json:"removed,omitempty"`
	// Adopted is the highest peer horizon adopted through resync (purge and
	// snapshot records).
	Adopted *Timestamp `json:"adopted,omitempty"`
	// Snapshot header fields: the change/position counter and HLC at compaction.
	Counter uint64     `json:"counter,omitempty"`
	HLC     *Timestamp `json:"hlc,omitempty"`
}

// durableBatchEntry is one entry of a batch record. Entry.Position is not
// serialized, so the local position travels next to it.
type durableBatchEntry struct {
	Entry    Entry  `json:"entry"`
	Position uint64 `json:"position"`
}

// CompactionResult reports one compaction.
type CompactionResult struct {
	RecordsBefore int
	RecordsAfter  int
	BytesBefore   uint64
	BytesAfter    uint64
}

// NewDurableStore opens or creates a durable state replica.
func NewDurableStore(cfg DurableStoreConfig) (*DurableStore, error) {
	return openDurableStore(cfg, false)
}

func openDurableStore(cfg DurableStoreConfig, offlineReset bool) (*DurableStore, error) {
	if strings.TrimSpace(cfg.Dir) == "" {
		return nil, fmt.Errorf("state durable store dir is required")
	}
	if cfg.TimeReference != nil && cfg.PhysicalClock != nil {
		return nil, fmt.Errorf("configure TimeReference or PhysicalClock, not both")
	}
	physical := cfg.PhysicalClock
	if cfg.TimeReference != nil {
		physical = cfg.TimeReference
	}
	core, err := newStoreCore(cfg.NodeID, cfg.Policy, physical, cfg.TombstoneRetention, cfg.MaxEntryBytes)
	if err != nil {
		return nil, err
	}
	if cfg.MaxBatchBytes < 0 {
		return nil, fmt.Errorf("state max batch bytes must be positive")
	}
	if cfg.MaxBatchBytes > 0 {
		core.maxBatchBytes = cfg.MaxBatchBytes
	}
	if err := os.MkdirAll(cfg.Dir, 0o700); err != nil {
		return nil, fmt.Errorf("create durable state dir %q: %w", cfg.Dir, err)
	}
	lockFile, err := os.OpenFile(filepath.Join(cfg.Dir, durableLockFile), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open durable state lock: %w", err)
	}
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lockFile.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, ErrDurableStoreLocked
		}
		return nil, fmt.Errorf("lock durable state dir %q: %w", cfg.Dir, err)
	}

	store := &DurableStore{
		storeCore:     core,
		dir:           cfg.Dir,
		lockFile:      lockFile,
		peerProgress:  make(map[string]uint64),
		peerNodes:     make(map[string]string),
		peerRefused:   make(map[string][]refusedPosition),
		preAppendHook: cfg.preAppendHook,
		wrapLog:       cfg.wrapLog,

		compactionHook:       cfg.compactionHook,
		compactionMinRecords: cfg.CompactionMinRecords,
	}
	core.archiveDir = cfg.Dir
	core.wrapResyncArchive = cfg.wrapResyncArchive
	core.syncResyncArchiveDir = cfg.syncResyncArchiveDir
	core.purgeHook = store.appendPurge
	core.batchHook = store.appendBatch
	if _, err := os.Stat(filepath.Join(cfg.Dir, clockRebuildPending)); !errors.Is(err, os.ErrNotExist) {
		_ = store.Close()
		if err != nil {
			return nil, fmt.Errorf("check clock rebuild marker: %w", err)
		}
		return nil, ErrClockRebuildIncomplete
	}
	if err := store.openManifest(); err != nil {
		_ = store.Close()
		return nil, err
	}
	if !offlineReset {
		if err := store.discardCompactionTemp(); err != nil {
			_ = store.Close()
			return nil, err
		}
	}
	// recoverLog also repairs an unconfirmed tail record and reports the append
	// offset left behind, so it must run before the log is opened for appending.
	// Offline reset must not change any state file until its archive is durable.
	if err := store.recoverLog(!offlineReset); err != nil {
		_ = store.Close()
		return nil, err
	}
	if !offlineReset {
		if err := store.checkClockUpgrade(); err != nil {
			_ = store.Close()
			return nil, err
		}
		store.hlc.ClockSuspect()
	}
	var logFile durableLog
	logFile, err = os.OpenFile(filepath.Join(cfg.Dir, durableLogFile), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("open durable state log: %w", err)
	}
	if cfg.wrapLog != nil {
		logFile = cfg.wrapLog(logFile)
	}
	store.logFile = logFile
	return store, nil
}

// Close releases the durable directory lock and marks the replica not ready.
func (s *DurableStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var errs []error
	if s.logFile != nil {
		errs = append(errs, s.logFile.Close())
		s.logFile = nil
	}
	if s.lockFile != nil {
		errs = append(errs, syscall.Flock(int(s.lockFile.Fd()), syscall.LOCK_UN))
		errs = append(errs, s.lockFile.Close())
		s.lockFile = nil
	}
	s.closed = true
	s.storeCore.markNotReady()
	return errors.Join(errs...)
}

// Put commits a durable local opaque value.
func (s *DurableStore) Put(ctx context.Context, key string, value []byte) (Entry, error) {
	return s.put(ctx, key, Mutation{Value: value}, s.appendEntry)
}

// Delete commits a durable local tombstone.
func (s *DurableStore) Delete(ctx context.Context, key string) (Entry, error) {
	return s.put(ctx, key, Mutation{Deleted: true}, s.appendEntry)
}

// CompareAndSet atomically commits a durable local mutation if the identity matches.
func (s *DurableStore) CompareAndSet(ctx context.Context, key string, expected EntryIdentity, mutation Mutation) (Entry, bool, error) {
	return s.compareAndSet(ctx, key, expected, mutation, s.appendEntry)
}

// Apply durably merges a remote entry before making it visible.
func (s *DurableStore) Apply(ctx context.Context, incoming Entry) (bool, error) {
	return s.groupApply(ctx, incoming)
}

// PeerProgress returns the last durably saved push position for peer.
func (s *DurableStore) PeerProgress(ctx context.Context, peer string) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.peerProgress[peer], nil
}

// SavePeerProgress durably records a successfully acknowledged push position.
// It does not know which node answered, so it clears the address's node
// mapping: GossipEngine vouches for a requester only through pushes whose
// response named the node.
func (s *DurableStore) SavePeerProgress(ctx context.Context, peer string, position uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(peer) == "" {
		return fmt.Errorf("state peer progress peer is required")
	}
	return s.appendPeerProgress(peer, "", position, nil)
}

func (s *DurableStore) openManifest() error {
	path := filepath.Join(s.dir, durableManifestFile)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		manifest := durableManifest{
			FormatVersion: durableFormatVersion,
			NodeID:        s.nodeID,
			PolicyID:      s.policy.ID(),
		}
		return writeManifest(path, manifest)
	}
	if err != nil {
		return fmt.Errorf("read durable state manifest: %w", err)
	}
	var manifest durableManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return fmt.Errorf("decode durable state manifest: %w", err)
	}
	if manifest.FormatVersion != durableFormatVersion {
		return fmt.Errorf("unsupported durable state format version %d", manifest.FormatVersion)
	}
	if manifest.NodeID != s.nodeID {
		return fmt.Errorf("durable state node id mismatch: got %q want %q", s.nodeID, manifest.NodeID)
	}
	if manifest.PolicyID != s.policy.ID() {
		return fmt.Errorf("durable state policy id mismatch: got %q want %q", s.policy.ID(), manifest.PolicyID)
	}
	return nil
}

func writeManifest(path string, manifest durableManifest) error {
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	tmp := path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("create durable state manifest temp: %w", err)
	}
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return fmt.Errorf("write durable state manifest temp: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("sync durable state manifest temp: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close durable state manifest temp: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("install durable state manifest: %w", err)
	}
	if dir, err := os.Open(filepath.Dir(path)); err == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	return nil
}

// recoverLog replays the durable log and records the append offset it leaves
// behind. Only an unterminated final line is repaired, because a record is
// written by a single Write call that ends in '\n': a missing terminator means
// the record was never confirmed. A corrupt or sequence-regressed record that is
// terminated (necessarily a record from an earlier, confirmed write) still
// refuses the directory.
func (s *DurableStore) recoverLog(repairTail bool) error {
	path := filepath.Join(s.dir, durableLogFile)
	mode := os.O_RDONLY
	if repairTail {
		mode = os.O_RDWR
	}
	opened, err := os.OpenFile(path, mode, 0o600)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open durable state log for recovery: %w", err)
	}
	var handle durableLog = opened
	if s.wrapLog != nil {
		handle = s.wrapLog(handle)
	}
	defer handle.Close()

	reader := bufio.NewReader(handle)
	var offset int64
	for lineNo := 1; ; lineNo++ {
		line, err := reader.ReadBytes('\n')
		if errors.Is(err, io.EOF) && len(line) == 0 {
			break
		}
		if errors.Is(err, io.EOF) && len(line) > 0 {
			if !repairTail {
				break
			}
			if truncErr := s.truncateLogTail(handle, offset); truncErr != nil {
				return errors.Join(fmt.Errorf("%w at line %d", ErrDurableLogTruncated, lineNo), truncErr)
			}
			slog.Warn("state: truncated unconfirmed tail record from durable log",
				"dir", s.dir,
				"line", lineNo,
				"tailBytes", len(line),
				"truncatedTo", offset,
			)
			break
		}
		if err != nil {
			return fmt.Errorf("read durable state log line %d: %w", lineNo, err)
		}
		var record durableRecord
		if err := json.Unmarshal(line, &record); err != nil {
			return fmt.Errorf("decode durable state log line %d: %w", lineNo, err)
		}
		if record.Type == durableRecordSnapshot && lineNo != 1 {
			return fmt.Errorf("replay durable state log line %d: snapshot header is only valid as the first record", lineNo)
		}
		if err := s.replayRecord(record); err != nil {
			return fmt.Errorf("replay durable state log line %d: %w", lineNo, err)
		}
		offset += int64(len(line))
		s.logRecords++
	}
	s.logOffset = uint64(offset)
	return nil
}

// truncateLogTail discards every byte after offset, the end of the last
// confirmed record. A truncate that fails leaves ambiguous bytes behind, so the
// caller refuses to open; a failed sync only means the repair may have to be
// repeated after a crash, and the next recovery repeats it.
func (s *DurableStore) truncateLogTail(handle durableLog, offset int64) error {
	if err := handle.Truncate(offset); err != nil {
		return fmt.Errorf("truncate incomplete durable log tail to %d: %w", offset, err)
	}
	if err := handle.Sync(); err != nil {
		slog.Warn("state: sync of repaired durable log tail failed", "dir", s.dir, "offset", offset, "err", err)
	}
	return nil
}

func (s *DurableStore) replayRecord(record durableRecord) error {
	if record.FormatVersion != durableFormatVersion {
		return fmt.Errorf("unsupported durable record format version %d", record.FormatVersion)
	}
	if record.Sequence == 0 {
		return fmt.Errorf("durable record sequence is required")
	}
	if record.Sequence <= s.nextSeq {
		return fmt.Errorf("durable record sequence regressed: got %d after %d", record.Sequence, s.nextSeq)
	}
	s.nextSeq = record.Sequence
	switch record.Type {
	case durableRecordEntry:
		if record.Entry == nil {
			return fmt.Errorf("durable entry record missing entry")
		}
		if record.Position == 0 {
			return fmt.Errorf("durable entry record missing local position")
		}
		record.Entry.Position = record.Position
		return s.restoreEntry(*record.Entry)
	case durableRecordBatch:
		if len(record.Batch) == 0 {
			return fmt.Errorf("durable batch record has no entries")
		}
		for _, item := range record.Batch {
			if item.Position == 0 {
				return fmt.Errorf("durable batch entry %q missing local position", item.Entry.Key)
			}
			entry := item.Entry
			entry.Position = item.Position
			if err := s.restoreEntry(entry); err != nil {
				return err
			}
		}
		return nil
	case "visibility":
		s.storeCore.mu.Lock()
		s.batchReferences = make(map[ChangeID]int)
		s.batchManifests = make(map[ChangeID]*Batch)
		s.manifestMembers = make(map[ChangeID]map[string]BatchMember)
		for _, e := range s.entries {
			if e.Manifest != nil {
				s.batchManifests[e.Manifest.ID] = (*Batch)(e.Manifest)
				s.manifestMembers[e.Manifest.ID] = indexBatchMembers((*Batch)(e.Manifest))
			}
		}
		for _, b := range record.Pending {
			if len(b.Members) > 0 {
				s.batchManifests[b.ID] = (*Batch)(b)
				s.manifestMembers[b.ID] = indexBatchMembers((*Batch)(b))
			}
		}
		for _, e := range s.entries {
			s.retainBatchLocked(e.Batch)
		}
		s.visible = make(map[string]Entry)
		s.visibleByPosition = newPositionIndex()
		s.completedBatches = make(map[ChangeID]bool)
		for _, id := range record.Completed {
			s.completedBatches[id] = true
			delete(s.pendingBatches, id)
		}
		for _, item := range record.Visible {
			e := item.Entry
			if item.Position == 0 {
				s.storeCore.mu.Unlock()
				return fmt.Errorf("visibility checkpoint missing position")
			}
			if err := s.policy.ValidateApply(e); err != nil {
				s.storeCore.mu.Unlock()
				return err
			}
			if err := validateBatch(e); err != nil {
				s.storeCore.mu.Unlock()
				return err
			}
			e.Position = item.Position
			s.setVisibleLocked(e)
		}
		s.pendingBatches = make(map[ChangeID]*Batch)
		for _, e := range s.entries {
			if e.Batch != nil && !s.completedBatches[e.Batch.ID] {
				s.pendingBatches[e.Batch.ID] = s.knownBatchLocked(e.Batch)
			}
		}
		for _, b := range record.Pending {
			if !s.completedBatches[b.ID] {
				s.pendingBatches[b.ID] = s.knownBatchLocked((*Batch)(b))
			}
		}
		// Recovery is still private: discard positions tentatively assigned while
		// replaying the raw snapshot. The checkpoint already includes publication.
		if record.Counter == 0 {
			s.storeCore.mu.Unlock()
			return fmt.Errorf("visibility checkpoint missing counter")
		}
		s.clock.value.Store(record.Counter)
		s.storeCore.mu.Unlock()
		return nil
	case durableRecordPeerProgress:
		if strings.TrimSpace(record.Peer) == "" {
			return fmt.Errorf("durable peer progress missing peer")
		}
		if record.Position > s.peerProgress[record.Peer] {
			s.peerProgress[record.Peer] = record.Position
		}
		s.setPeerNodeLocked(record.Peer, record.PeerNodeID)
		if record.Refused != nil {
			for _, r := range *record.Refused {
				if r.Position == 0 || strings.TrimSpace(r.Key) == "" {
					return fmt.Errorf("invalid refused position in peer progress")
				}
			}
			s.peerRefused[record.Peer] = append([]refusedPosition(nil), (*record.Refused)...)
		}
		return nil
	case durableRecordSnapshot:
		if record.Resync != nil {
			s.storeCore.resync = copyResyncStatus(*record.Resync)
		}
		s.clock.SetAtLeast(record.Counter)
		s.hlc.Restore(timestampValue(record.HLC))
		s.storeCore.mu.Lock()
		s.storeCore.applyPurgeLocked(purgeSet{Horizon: timestampValue(record.Horizon), Floor: record.Floor, Adopted: timestampValue(record.Adopted)})
		s.storeCore.mu.Unlock()
		return nil
	case durableRecordPurge:
		s.storeCore.mu.Lock()
		s.storeCore.applyPurgeLocked(purgeSet{Horizon: timestampValue(record.Horizon), Floor: record.Floor, Removed: record.Removed, Adopted: timestampValue(record.Adopted), Resync: record.Resync})
		s.publishLocked(nil)
		s.storeCore.mu.Unlock()
		return nil
	default:
		return fmt.Errorf("unknown durable record type %q", record.Type)
	}
}

func (s *DurableStore) appendEntry(entry Entry) error {
	entry = copyEntry(entry)
	return s.appendRecord(durableRecord{
		Type:     durableRecordEntry,
		Entry:    &entry,
		Position: entry.Position,
	}, func() {
	})
}

// appendBatch writes the accepted entries of one resync snapshot page as a
// single record, so the whole page costs one fsync and is recovered all or
// nothing.
func (s *DurableStore) appendBatch(entries []Entry) error {
	batch := make([]durableBatchEntry, len(entries))
	for index, entry := range entries {
		batch[index] = durableBatchEntry{Entry: copyEntry(entry), Position: entry.Position}
	}
	return s.appendRecord(durableRecord{Type: durableRecordBatch, Batch: batch}, func() {})
}

func (s *DurableStore) appendPurge(set purgeSet) error {
	return s.appendRecord(durableRecord{
		Type:    durableRecordPurge,
		Horizon: timestampPtr(set.Horizon),
		Floor:   set.Floor,
		Removed: append([]removedEntry(nil), set.Removed...),
		Resync:  set.Resync,
		Adopted: timestampPtr(set.Adopted),
	}, func() {})
}

func (s *DurableStore) appendPeerProgress(peer, nodeID string, position uint64, refused *[]refusedPosition) error {
	return s.appendRecord(durableRecord{
		Type:       durableRecordPeerProgress,
		Peer:       peer,
		Position:   position,
		PeerNodeID: nodeID,
		Refused:    refused,
	}, func() {
		if position > s.peerProgress[peer] {
			s.peerProgress[peer] = position
		}
		s.setPeerNodeLocked(peer, nodeID)
		if refused != nil {
			s.peerRefused[peer] = append([]refusedPosition(nil), (*refused)...)
		}
	})
}

// setPeerNodeLocked records the node that answered the latest acknowledged push
// at peer. An empty node ID (a 03b node, a record written by 03b, or a
// SavePeerProgress call that does not know the answering node) clears the
// mapping: that address then vouches for nobody until a push response names
// its node again. Callers hold s.mu or run during replay.
func (s *DurableStore) setPeerNodeLocked(peer, nodeID string) {
	if nodeID == "" {
		delete(s.peerNodes, peer)
		return
	}
	s.peerNodes[peer] = nodeID
}

// savePeerAck durably records an acknowledged push position together with the
// node ID that answered at peer.
func (s *DurableStore) savePeerAck(ctx context.Context, peer, nodeID string, position uint64, refused []refusedPosition) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(peer) == "" {
		return fmt.Errorf("state peer progress peer is required")
	}
	if refused == nil {
		refused = []refusedPosition{}
	}
	return s.appendPeerProgress(peer, nodeID, position, &refused)
}

// peersAnsweringAs returns the peer addresses whose latest acknowledged push
// was answered by nodeID.
func (s *DurableStore) peersAnsweringAs(nodeID string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var peers []string
	for peer, id := range s.peerNodes {
		if id == nodeID {
			peers = append(peers, peer)
		}
	}
	return peers
}

// appendRecord writes one record and syncs it before apply runs. A failed or
// short write, and a failed sync, are rolled back by truncating the log to the
// pre-append offset, so the log never keeps a byte the store did not confirm.
// nextSeq is only advanced by confirmed records: after a successful rollback the
// discarded sequence is reused, and that is safe precisely because no byte of it
// remains in the log. If the rollback itself fails the store becomes permanently
// unwritable instead of risking a second record with an ambiguous prefix.
func (s *DurableStore) appendRecord(record durableRecord, apply func()) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.permanentErr != nil {
		return s.permanentErr
	}
	if s.closed || s.logFile == nil {
		return fmt.Errorf("durable state store is closed")
	}
	record.FormatVersion = durableFormatVersion
	record.Sequence = s.nextSeq + 1
	if s.preAppendHook != nil {
		if err := s.preAppendHook(record); err != nil {
			return err
		}
	}
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	data = append(data, '\n')

	startOffset := s.logOffset
	written, writeErr := s.logFile.Write(data)
	if writeErr == nil && written != len(data) {
		writeErr = io.ErrShortWrite
	}
	if writeErr != nil {
		return s.failAppend(startOffset, fmt.Errorf("append durable state log (%d of %d bytes): %w", written, len(data), writeErr))
	}
	if err := s.logFile.Sync(); err != nil {
		return s.failAppend(startOffset, fmt.Errorf("sync durable state log: %w", err))
	}
	s.logOffset = startOffset + uint64(len(data))
	s.logRecords++
	s.nextSeq = record.Sequence
	apply()
	return nil
}

// failAppend rolls the log back to offset and returns the original failure. It
// returns ErrDurableStoreUnwritable when the rollback fails, which permanently
// disables writes.
func (s *DurableStore) failAppend(offset uint64, failure error) error {
	if rollbackErr := s.rollbackAppend(offset); rollbackErr != nil {
		s.permanentErr = errors.Join(ErrDurableStoreUnwritable, failure, rollbackErr)
		slog.Error("state: durable append rollback failed; store is now permanently unwritable",
			"dir", s.dir,
			"offset", offset,
			"err", s.permanentErr,
		)
		return s.permanentErr
	}
	return failure
}

// rollbackAppend discards every byte after offset and best-effort syncs the log,
// so a following append cannot leave a torn or duplicated record. It reports an
// error only when the bytes could not be discarded.
func (s *DurableStore) rollbackAppend(offset uint64) error {
	var errs []error
	if err := s.logFile.Truncate(int64(offset)); err != nil {
		errs = append(errs, fmt.Errorf("truncate durable state log to %d: %w", offset, err))
	}
	if _, err := s.logFile.Seek(int64(offset), io.SeekStart); err != nil {
		errs = append(errs, fmt.Errorf("seek durable state log to %d: %w", offset, err))
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	if err := s.logFile.Sync(); err != nil {
		// Best effort: the bytes are already gone from the file. A failed sync here
		// only means the removal may not survive a crash, and a crash cannot make a
		// following append collide because recovery re-derives nextSeq from the log.
		slog.Warn("state: durable append rollback sync failed", "dir", s.dir, "offset", offset, "err", err)
	}
	return nil
}

// discardCompactionTemp removes a compaction output that was never installed.
// The rename is the commit point of a compaction, so a temp file that still
// exists on open is incomplete or uninstalled, and state.log is authoritative.
func (s *DurableStore) discardCompactionTemp() error {
	path := filepath.Join(s.dir, durableCompactTmpFile)
	err := os.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("remove uninstalled durable compaction temp: %w", err)
	}
	slog.Warn("state: discarded uninstalled durable log compaction", "dir", s.dir)
	return nil
}

// CompactIfNeeded compacts when CompactionMinRecords is set, the log holds at
// least that many records and at least twice as many as a fresh snapshot.
func (s *DurableStore) CompactIfNeeded(ctx context.Context) (bool, error) {
	if s.compactionMinRecords <= 0 {
		return false, nil
	}
	s.storeCore.mu.RLock()
	snapshotRecords := 1 + len(s.storeCore.entries)
	s.storeCore.mu.RUnlock()
	s.mu.Lock()
	records := s.logRecords
	snapshotRecords += len(s.peerProgress)
	s.mu.Unlock()
	if records < s.compactionMinRecords || records < 2*snapshotRecords {
		return false, nil
	}
	if _, err := s.Compact(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// Compact rewrites the log as the current snapshot: a header with counters,
// HLC, GC horizon and floor, one record per current entry (uncollected
// tombstones included) and one per peer progress. It is installed through a
// synced temp file, rename and directory sync. Failures before the rename leave
// the old log in place and the store writable; failures after it make the store
// fail-closed, because later appends could otherwise land in a file whose
// directory entry is not durable.
func (s *DurableStore) Compact(ctx context.Context) (CompactionResult, error) {
	if err := ctx.Err(); err != nil {
		return CompactionResult{}, err
	}
	// commitMu excludes every entry mutation; s.mu excludes appends and progress.
	s.storeCore.commitMu.Lock()
	defer s.storeCore.commitMu.Unlock()
	s.storeCore.mu.RLock()
	entries := s.storeCore.positionEntriesLocked(0, 0)
	horizon := s.storeCore.horizon
	floor := s.storeCore.floor
	adopted := s.storeCore.adopted
	resync := copyResyncStatus(s.storeCore.resync)
	visible := make([]durableBatchEntry, 0, len(s.visible))
	for _, e := range s.visibleEntriesLocked(0, 0) {
		visible = append(visible, durableBatchEntry{Entry: e, Position: e.Position})
	}
	pending := make([]*BatchManifest, 0, len(s.pendingBatches))
	for _, b := range s.pendingBatches {
		pending = append(pending, (*BatchManifest)(copyBatch(s.knownBatchLocked(b))))
	}
	completed := make([]ChangeID, 0)
	active := make(map[ChangeID]bool)
	for _, e := range entries {
		if e.Manifest != nil {
			active[e.Manifest.ID] = true
		}
		if e.Batch != nil {
			active[e.Batch.ID] = true
		}
	}
	for _, e := range visible {
		if e.Entry.Batch != nil {
			active[e.Entry.Batch.ID] = true
		}
	}
	for id := range active {
		if s.completedBatches[id] {
			completed = append(completed, id)
		}
	}
	sort.Slice(completed, func(i, j int) bool {
		if completed[i].OriginNodeID != completed[j].OriginNodeID {
			return completed[i].OriginNodeID < completed[j].OriginNodeID
		}
		return completed[i].Counter < completed[j].Counter
	})
	s.storeCore.mu.RUnlock()
	counter := s.clock.Current()
	hlc := s.hlc.Current()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.permanentErr != nil {
		return CompactionResult{}, s.permanentErr
	}
	if s.closed || s.logFile == nil {
		return CompactionResult{}, fmt.Errorf("durable state store is closed")
	}
	result := CompactionResult{RecordsBefore: s.logRecords, BytesBefore: s.logOffset}

	records := make([]durableRecord, 0, 1+len(entries)+len(s.peerProgress))
	records = append(records, durableRecord{
		Type:    durableRecordSnapshot,
		Counter: counter,
		HLC:     timestampPtr(hlc),
		Horizon: timestampPtr(horizon),
		Floor:   floor,
		Adopted: timestampPtr(adopted),
		Resync:  &resync,
	})
	for index := range entries {
		entry := entries[index]
		records = append(records, durableRecord{Type: durableRecordEntry, Entry: &entry, Position: entry.Position})
	}
	if len(active) > 0 || len(pending) > 0 {
		records = append(records, durableRecord{Type: "visibility", Counter: counter, Visible: visible, Completed: completed, Pending: pending})
	}
	peers := make([]string, 0, len(s.peerProgress))
	for peer := range s.peerProgress {
		peers = append(peers, peer)
	}
	sort.Strings(peers)
	for _, peer := range peers {
		refused := append([]refusedPosition{}, s.peerRefused[peer]...)
		records = append(records, durableRecord{Type: durableRecordPeerProgress, Peer: peer, Position: s.peerProgress[peer], PeerNodeID: s.peerNodes[peer], Refused: &refused})
	}
	sequence := s.nextSeq
	for index := range records {
		sequence++
		records[index].FormatVersion = durableFormatVersion
		records[index].Sequence = sequence
	}

	tmpPath := filepath.Join(s.dir, durableCompactTmpFile)
	logPath := filepath.Join(s.dir, durableLogFile)
	written, err := s.writeCompactionTemp(tmpPath, records)
	if err != nil {
		_ = os.Remove(tmpPath)
		return result, err
	}
	// Each step's injected failure and its real failure share one branch.
	err = s.compactionStep(compactStepRename)
	if err == nil {
		err = os.Rename(tmpPath, logPath)
	}
	if err != nil {
		_ = os.Remove(tmpPath)
		return result, fmt.Errorf("install durable log compaction: %w", err)
	}

	// The compacted log is installed. From here on a failure must not let the
	// store keep appending, so it becomes fail-closed; a restart recovers from
	// whichever complete log the directory holds.
	err = s.compactionStep(compactStepSyncDir)
	if err == nil {
		err = syncDir(s.dir)
	}
	if err != nil {
		return result, s.failCompaction(fmt.Errorf("sync durable state dir after compaction: %w", err))
	}
	var opened *os.File
	err = s.compactionStep(compactStepReopen)
	if err == nil {
		opened, err = os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0o600)
	}
	if err != nil {
		return result, s.failCompaction(fmt.Errorf("reopen compacted durable log: %w", err))
	}
	var handle durableLog = opened
	if s.wrapLog != nil {
		handle = s.wrapLog(handle)
	}
	if err := s.logFile.Close(); err != nil {
		slog.Warn("state: closing pre-compaction durable log failed", "dir", s.dir, "err", err)
	}
	s.logFile = handle
	s.logOffset = written
	s.logRecords = len(records)
	s.nextSeq = sequence
	result.RecordsAfter = len(records)
	result.BytesAfter = written
	return result, nil
}

// writeCompactionTemp writes and syncs the compaction output. Writes go through
// the same durableLog wrapper as appends so tests can fail them for real.
func (s *DurableStore) writeCompactionTemp(path string, records []durableRecord) (uint64, error) {
	opened, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return 0, fmt.Errorf("create durable compaction temp: %w", err)
	}
	var handle durableLog = opened
	if s.wrapLog != nil {
		handle = s.wrapLog(handle)
	}
	fail := func(err error) (uint64, error) {
		_ = handle.Close()
		return 0, err
	}
	var written uint64
	for _, record := range records {
		data, err := json.Marshal(record)
		if err != nil {
			return fail(err)
		}
		data = append(data, '\n')
		n, err := handle.Write(data)
		if err == nil && n != len(data) {
			err = io.ErrShortWrite
		}
		if err != nil {
			return fail(fmt.Errorf("write durable compaction temp (%d of %d bytes): %w", n, len(data), err))
		}
		written += uint64(len(data))
	}
	if err := s.compactionStep(compactStepWriteTmp); err != nil {
		return fail(fmt.Errorf("write durable compaction temp: %w", err))
	}
	err = s.compactionStep(compactStepSyncTmp)
	if err == nil {
		err = handle.Sync()
	}
	if err != nil {
		return fail(fmt.Errorf("sync durable compaction temp: %w", err))
	}
	if err := handle.Close(); err != nil {
		return 0, fmt.Errorf("close durable compaction temp: %w", err)
	}
	return written, nil
}

func (s *DurableStore) compactionStep(step string) error {
	if s.compactionHook == nil {
		return nil
	}
	return s.compactionHook(step)
}

// failCompaction makes the store permanently unwritable after the compacted log
// was installed but could not be made durable or reopened.
func (s *DurableStore) failCompaction(failure error) error {
	s.permanentErr = errors.Join(ErrDurableStoreUnwritable, failure)
	slog.Error("state: durable log compaction could not be completed after install; store is now permanently unwritable",
		"dir", s.dir,
		"err", s.permanentErr,
	)
	return s.permanentErr
}

func syncDir(dir string) error {
	handle, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := handle.Sync()
	closeErr := handle.Close()
	return errors.Join(syncErr, closeErr)
}

func (s *DurableStore) peerRefusals(ctx context.Context, peer string) ([]refusedPosition, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]refusedPosition(nil), s.peerRefused[peer]...), nil
}
