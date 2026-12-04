package state

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
)

const (
	intervalLeafKeys = 32
	minHashBudget    = 2048 // smaller envelopes use the complete-record paging path
)

// An immutable derived snapshot of received metadata, including hidden members
// and manifest tombstones. It is never persisted or used for publication/GC.
type intervalSnapshot struct {
	revision uint64
	digest   []KeyDigest
	hashes   [][sha256.Size]byte
}

func newIntervalSnapshot(ctx context.Context, digest []KeyDigest) (*intervalSnapshot, error) {
	s := &intervalSnapshot{digest: digest, hashes: make([][sha256.Size]byte, len(digest))}
	for i, item := range digest {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		raw, err := json.Marshal(item)
		if err != nil {
			return nil, err
		}
		s.hashes[i] = sha256.Sum256(raw)
	}
	return s, nil
}
func (s *intervalSnapshot) bounds(start, end string) (int, int) {
	lo := sort.Search(len(s.digest), func(i int) bool { return s.digest[i].Key >= start })
	hi := len(s.digest)
	if end != "" {
		hi = sort.Search(len(s.digest), func(i int) bool { return s.digest[i].Key >= end })
	}
	return lo, hi
}
func (s *intervalSnapshot) hash(ctx context.Context, lo, hi int) (string, error) {
	h := sha256.New()
	_, _ = h.Write([]byte("outpostnet.interval/v1\n"))
	for i := lo; i < hi; i++ {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		_, _ = h.Write(s.hashes[i][:])
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// Cache construction snapshots immutable entry references and the revision under
// mu, then runs policy callbacks after unlocking. Writers can commit meanwhile;
// the next reader sees the newer revision. Every set/remove invalidates the cache,
// including recovery, GC, resync and D5. hashMu serializes only cache readers.
func (s *storeCore) intervalSnapshot(ctx context.Context) (*intervalSnapshot, error) {
	s.hashMu.Lock()
	defer s.hashMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	revision := s.hashRevision
	if s.hashCache != nil && s.hashCache.revision == revision {
		s.mu.RUnlock()
		return s.hashCache, nil
	}
	entries := make([]Entry, 0, s.byKey.Len())
	s.byKey.Ascend(func(ref entryRef) bool { entries = append(entries, s.entries[ref.key]); return ctx.Err() == nil })
	s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	snapshot := &intervalSnapshot{digest: make([]KeyDigest, len(entries)), hashes: make([][sha256.Size]byte, len(entries))}
	// Merge the old and new key orders. Unchanged identities have immutable
	// metadata, so a small write set need not rerun policy/JSON for all keys.
	previous := s.hashCache
	j := 0
	for i, e := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if previous != nil {
			for j < len(previous.digest) && previous.digest[j].Key < e.Key {
				j++
			}
			if j < len(previous.digest) {
				old := previous.digest[j]
				if old.Key == e.Key && old.Record.Version == e.Version && old.Record.ChangeID == e.ChangeID && old.Record.Deleted == e.Deleted {
					snapshot.digest[i] = old
					snapshot.hashes[i] = previous.hashes[j]
					continue
				}
			}
		}
		item := KeyDigest{e.Key, newDigestRecord(e, s.policy)}
		raw, err := json.Marshal(item)
		if err != nil {
			return nil, err
		}
		snapshot.digest[i] = item
		snapshot.hashes[i] = sha256.Sum256(raw)
	}
	snapshot.revision = revision
	s.hashCache = snapshot
	return snapshot, nil
}
func (g *GossipEngine) intervalSnapshot(ctx context.Context) (*intervalSnapshot, error) {
	if s, ok := g.store.(interface {
		intervalSnapshot(context.Context) (*intervalSnapshot, error)
	}); ok {
		return s.intervalSnapshot(ctx)
	}
	digest, err := g.localDigestEntries(ctx)
	if err != nil {
		return nil, err
	}
	return newIntervalSnapshot(ctx, digest)
}
func (g *GossipEngine) pullIntervalRound(ctx context.Context, addr string) error {
	if g.maxDigestBytes < minHashBudget {
		digest, err := g.localDigestEntries(ctx)
		if err != nil {
			return err
		}
		return g.pullDigestInterval(ctx, addr, digest, "", "")
	}
	snapshot, err := g.intervalSnapshot(ctx)
	if err != nil {
		return err
	}
	return g.pullHashInterval(ctx, addr, snapshot, 0, len(snapshot.digest), "", "")
}

func (g *GossipEngine) pullHashInterval(ctx context.Context, addr string, s *intervalSnapshot, lo, hi int, start, end string) error {
	// Small and empty intervals use complete paged records. Responder-only keys
	// still lie within these bounds and are returned by ordinary diff paging.
	if hi-lo <= intervalLeafKeys {
		return g.pullDigestInterval(ctx, addr, s.digest[lo:hi], start, end)
	}
	hash, err := s.hash(ctx, lo, hi)
	if err != nil {
		return err
	}
	req := PullRequest{TimeSample: g.timeSample(), ProtocolVersion: StateProtocolVersion, PolicyID: g.policy.ID(), SourceNodeID: g.nodeID, GCHorizon: g.localHorizon(), StartKey: &start, EndKey: end, RangeHash: hash, MaxBytes: defaultMaxResponseBytes}
	raw, err := json.Marshal(req)
	if err != nil {
		return err
	}
	if int64(len(raw)) > g.maxDigestBytes {
		return &DigestEntryTooLargeError{Key: start, Bytes: int64(len(raw)), MaxBytes: g.maxDigestBytes}
	}
	resp, err := g.pullExchange(ctx, addr, req)
	if err != nil {
		return err
	}
	if resp == nil {
		return fmt.Errorf("empty interval hash response")
	}
	if err := g.checkPeerHorizon(addr, timestampValue(resp.GCHorizon)); err != nil {
		return err
	}
	if resp.RangeEqual == nil || len(resp.Entries) != 0 || resp.More || resp.NextKey != "" || resp.NextSincePosition != 0 {
		return fmt.Errorf("invalid interval hash response")
	}
	if *resp.RangeEqual {
		return nil
	}
	// Actual requester keys give a balanced, finite partition without gaps, even
	// when a parent contains remote-only keys before, between or after our keys.
	mid := (lo + hi) / 2
	boundary := s.digest[mid].Key
	if err := g.pullHashInterval(ctx, addr, s, lo, mid, start, boundary); err != nil {
		return err
	}
	return g.pullHashInterval(ctx, addr, s, mid, hi, boundary, end)
}
func (g *GossipEngine) handleIntervalHash(ctx context.Context, req PullRequest, resp *PullResponse, horizon Timestamp) (*PullResponse, error) {
	decoded, err := hex.DecodeString(req.RangeHash)
	if err != nil || len(decoded) != sha256.Size || req.StartKey == nil || (req.EndKey != "" && req.EndKey <= *req.StartKey) || req.AfterKey != "" || req.SincePosition != 0 || req.Limit != 0 || len(req.Digest) != 0 || req.MaxBytes < 0 {
		return nil, fmt.Errorf("invalid interval hash request")
	}
	if err := g.checkRequesterHorizon(ctx, horizon, req.GCHorizon, req.SourceNodeID); err != nil {
		return nil, err
	}
	s, err := g.intervalSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	lo, hi := s.bounds(*req.StartKey, req.EndKey)
	local, err := s.hash(ctx, lo, hi)
	if err != nil {
		return nil, err
	}
	equal := local == req.RangeHash
	resp.RangeEqual = &equal
	// Equality proves receipt of exactly this snapshot, not newer state that may
	// have committed while hashing. Only records in this interval can confirm.
	if equal {
		err = g.confirmDigestRefusalsWith(ctx, req.SourceNodeID, func(key string) (DigestRecord, bool) {
			i := sort.Search(hi-lo, func(i int) bool { return s.digest[lo+i].Key >= key }) + lo
			if i < hi && s.digest[i].Key == key {
				return s.digest[i].Record, true
			}
			return DigestRecord{}, false
		})
		if err != nil {
			return nil, err
		}
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		return nil, err
	}
	if req.MaxBytes > 0 && int64(len(raw)+1) > req.MaxBytes {
		return nil, fmt.Errorf("interval hash response exceeds %d bytes", req.MaxBytes)
	}
	return resp, nil
}
