package state

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"sync"

	"github.com/google/btree"
)

const (
	intervalLeafKeys = 32
	minHashBudget    = 2048 // smaller envelopes use the complete-record paging path
)

// An immutable derived snapshot of received metadata, including hidden members
// and manifest tombstones. It is never persisted or used for publication/GC.
type intervalSnapshot struct {
	tree   *btree.BTreeG[*intervalItem]
	digest []KeyDigest
	hashes [][sha256.Size]byte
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

// Each immutable received entry owns its lazy metadata/hash. Copy-on-write
// B-tree views share unchanged entries; policy callbacks run outside store mu.
type intervalItem struct {
	entry  Entry
	once   sync.Once
	digest KeyDigest
	hash   [sha256.Size]byte
	err    error
}

func newIntervalIndex() *btree.BTreeG[*intervalItem] {
	return btree.NewG(32, func(a, b *intervalItem) bool { return a.entry.Key < b.entry.Key })
}
func (i *intervalItem) metadata(policy MergePolicy) (KeyDigest, [sha256.Size]byte, error) {
	i.once.Do(func() {
		i.digest = KeyDigest{i.entry.Key, newDigestRecord(i.entry, policy)}
		raw, err := json.Marshal(i.digest)
		i.err = err
		if err == nil {
			i.hash = sha256.Sum256(raw)
		}
	})
	return i.digest, i.hash, i.err
}
func (s *storeCore) intervalSnapshot(ctx context.Context) (*intervalSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Clone changes the COW owner of the source tree, so it requires the write lock.
	s.mu.Lock()
	tree := s.intervalIndex.Clone()
	s.mu.Unlock()
	return &intervalSnapshot{tree: tree}, nil
}
func (s *intervalSnapshot) materialize(ctx context.Context, policy MergePolicy) error {
	if s.tree == nil {
		return nil
	}
	s.digest = make([]KeyDigest, 0, s.tree.Len())
	s.hashes = make([][sha256.Size]byte, 0, s.tree.Len())
	var err error
	s.tree.Ascend(func(i *intervalItem) bool {
		if err = ctx.Err(); err != nil {
			return false
		}
		var d KeyDigest
		var h [sha256.Size]byte
		d, h, err = i.metadata(policy)
		if err != nil {
			return false
		}
		s.digest = append(s.digest, d)
		s.hashes = append(s.hashes, h)
		return true
	})
	return err
}
func (s *intervalSnapshot) hashRange(ctx context.Context, start, end string, policy MergePolicy) (string, error) {
	if s.tree == nil {
		lo, hi := s.bounds(start, end)
		return s.hash(ctx, lo, hi)
	}
	h := sha256.New()
	_, _ = h.Write([]byte("outpostnet.interval/v1\n"))
	var err error
	s.tree.AscendGreaterOrEqual(&intervalItem{entry: Entry{Key: start}}, func(i *intervalItem) bool {
		if end != "" && i.entry.Key >= end {
			return false
		}
		if err = ctx.Err(); err != nil {
			return false
		}
		var sum [sha256.Size]byte
		_, sum, err = i.metadata(policy)
		if err != nil {
			return false
		}
		_, _ = h.Write(sum[:])
		return true
	})
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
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
	if err := snapshot.materialize(ctx, g.policy); err != nil {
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
	local, err := s.hashRange(ctx, *req.StartKey, req.EndKey, g.policy)
	if err != nil {
		return nil, err
	}
	equal := local == req.RangeHash
	resp.RangeEqual = &equal
	// Equality proves receipt of exactly this snapshot, not newer state that may
	// have committed while hashing. Only records in this interval can confirm.
	if equal {
		err = g.confirmDigestRefusalsWith(ctx, req.SourceNodeID, func(key string) (DigestRecord, bool) {
			if s.tree != nil {
				item, ok := s.tree.Get(&intervalItem{entry: Entry{Key: key}})
				if ok && key >= *req.StartKey && (req.EndKey == "" || key < req.EndKey) {
					d, _, _ := item.metadata(g.policy)
					return d.Record, true
				}
			} else {
				lo, hi := s.bounds(*req.StartKey, req.EndKey)
				i := sort.Search(hi-lo, func(i int) bool { return s.digest[lo+i].Key >= key }) + lo
				if i < hi && s.digest[i].Key == key {
					return s.digest[i].Record, true
				}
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
