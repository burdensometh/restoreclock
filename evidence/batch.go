package evidence

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

var (
	ErrBatchConflict   = errors.New("evidence batch key reused with different content")
	ErrBatchGeneration = errors.New("evidence batch would mix registry generations")
)

// BatchRequest replaces a set of component evidence revisions as one unit.
// Revision zero asks the store to assign the next revision for that component;
// a non-zero revision must be exactly the next revision at commit time. Retrying
// the same key with the same content therefore never advances revisions twice.
type BatchRequest struct {
	Key                string
	RegistryGeneration uint64
	Components         []ComponentEvidence
	CollectedAt        time.Time
}

// BatchComponent records the durable identity of one member of a batch.
type BatchComponent struct {
	ComponentID        string   `json:"component_id"`
	Revision           uint64   `json:"revision"`
	RegistryGeneration uint64   `json:"registry_generation"`
	EvidenceIdentity   string   `json:"evidence_identity"`
	SnapshotDigest     string   `json:"snapshot_digest"`
	SegmentDigests     []string `json:"segment_digests,omitempty"`
}

// Batch is the atomically published result of one collection. The evidence
// store resolves component revisions through the head pointer that names it,
// so a planner either sees every member of the batch or none of them.
type Batch struct {
	ID                 string           `json:"id"`
	RegistryGeneration uint64           `json:"registry_generation"`
	Components         []BatchComponent `json:"components"`
	CollectedAt        time.Time        `json:"collected_at"`
	CommittedAt        time.Time        `json:"committed_at"`
}

// Head is the single visibility switch for the evidence store. It is replaced
// with an atomic rename only after every member revision has been durably
// written and validated.
type Head struct {
	BatchID            string            `json:"batch_id"`
	RegistryGeneration uint64            `json:"registry_generation"`
	Revisions          map[string]uint64 `json:"revisions"`
	UpdatedAt          time.Time         `json:"updated_at"`
}

type batchReceipt struct {
	Key           string `json:"key"`
	ContentDigest string `json:"content_digest"`
	BatchID       string `json:"batch_id"`
}

type batchContent struct {
	RegistryGeneration uint64                  `json:"registry_generation"`
	Components         []batchContentComponent `json:"components"`
}

type batchContentComponent struct {
	ComponentID        string        `json:"component_id"`
	RegistryGeneration uint64        `json:"registry_generation"`
	Revision           uint64        `json:"revision"`
	Snapshot           Snapshot      `json:"snapshot"`
	Segments           []Segment     `json:"segments,omitempty"`
	Barriers           []BarrierMark `json:"barriers,omitempty"`
	Revoked            bool          `json:"revoked,omitempty"`
	RevokeReason       string        `json:"revoke_reason,omitempty"`
}

// CommitBatch validates every member's payload digest and registry generation
// before touching the head pointer. Either all requested revisions become
// visible together or the previous head - and therefore the previous
// revisions - stay in force.
func (s *Store) CommitBatch(req BatchRequest) (Batch, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if strings.TrimSpace(req.Key) == "" {
		return Batch{}, false, errors.New("evidence batch key is required")
	}
	if req.RegistryGeneration == 0 {
		return Batch{}, false, errors.New("evidence batch registry generation is required")
	}
	if len(req.Components) == 0 {
		return Batch{}, false, errors.New("evidence batch has no components")
	}
	contentDigest, err := batchContentDigest(req.Components)
	if err != nil {
		return Batch{}, false, err
	}
	id := batchIdentity(req.Key, contentDigest)

	// A committed receipt pins the key to this content. Reusing the key with
	// different content is a conflict rather than a second revision bump.
	if receipt, err := s.readBatchReceiptUnlocked(req.Key); err == nil {
		if receipt.ContentDigest != contentDigest {
			return Batch{}, false, fmt.Errorf("%w: %s", ErrBatchConflict, req.Key)
		}
		batch, err := s.batchUnlocked(receipt.BatchID)
		return batch, true, err
	} else if !os.IsNotExist(err) {
		return Batch{}, false, err
	}

	head, headErr := s.headUnlocked()
	if headErr != nil && !os.IsNotExist(headErr) {
		return Batch{}, false, headErr
	}
	// Recovery path: the head was switched before the receipt was written.
	if headErr == nil && head.BatchID == id {
		batch, err := s.batchUnlocked(id)
		if err == nil {
			return batch, true, nil
		}
	}

	present := map[string]bool{}
	ids := make([]string, 0, len(req.Components))
	for _, e := range req.Components {
		if e.ComponentID == "" {
			return Batch{}, false, errors.New("evidence component id is required")
		}
		if present[e.ComponentID] {
			return Batch{}, false, fmt.Errorf("evidence batch repeats component %s", e.ComponentID)
		}
		present[e.ComponentID] = true
		ids = append(ids, e.ComponentID)
	}
	sort.Strings(ids)

	revisions := map[string]uint64{}
	if headErr == nil {
		for component, revision := range head.Revisions {
			revisions[component] = revision
		}
		// A new generation may replace the whole visible set; it may never
		// leave an untouched component at the previous generation.
		if head.RegistryGeneration != req.RegistryGeneration {
			for component := range head.Revisions {
				if !present[component] {
					return Batch{}, false, fmt.Errorf("%w: %s would remain at generation %d", ErrBatchGeneration, component, head.RegistryGeneration)
				}
			}
		}
	}

	resolved := make([]ComponentEvidence, 0, len(req.Components))
	members := make([]BatchComponent, 0, len(req.Components))
	for _, e := range req.Components {
		if e.RegistryGeneration != req.RegistryGeneration {
			return Batch{}, false, fmt.Errorf("%w: %s has generation %d, batch declares %d", ErrBatchGeneration, e.ComponentID, e.RegistryGeneration, req.RegistryGeneration)
		}
		next := revisions[e.ComponentID] + 1
		if e.Revision == 0 {
			e.Revision = next
		} else if e.Revision != next {
			return Batch{}, false, fmt.Errorf("%w: component %s current=%d requested=%d", ErrRevisionConflict, e.ComponentID, revisions[e.ComponentID], e.Revision)
		}
		if err := e.Validate(); err != nil {
			return Batch{}, false, fmt.Errorf("component %s: %w", e.ComponentID, err)
		}
		// Digest checks run for every member before any revision file or
		// manifest is written.
		if err := s.verifyPayloads(e); err != nil {
			return Batch{}, false, fmt.Errorf("component %s: %w", e.ComponentID, err)
		}
		identity, err := e.Identity()
		if err != nil {
			return Batch{}, false, err
		}
		member := BatchComponent{ComponentID: e.ComponentID, Revision: e.Revision, RegistryGeneration: e.RegistryGeneration, EvidenceIdentity: identity, SnapshotDigest: e.Snapshot.Digest}
		for _, segment := range e.Segments {
			member.SegmentDigests = append(member.SegmentDigests, segment.Digest)
		}
		revisions[e.ComponentID] = e.Revision
		resolved = append(resolved, e)
		members = append(members, member)
	}
	sort.Slice(members, func(i, j int) bool { return members[i].ComponentID < members[j].ComponentID })
	sort.Slice(resolved, func(i, j int) bool { return resolved[i].ComponentID < resolved[j].ComponentID })

	collectedAt := req.CollectedAt
	if collectedAt.IsZero() {
		collectedAt = time.Now().UTC()
	}
	batch := Batch{ID: id, RegistryGeneration: req.RegistryGeneration, Components: members, CollectedAt: collectedAt, CommittedAt: time.Now().UTC()}

	// Stage every revision first. These files are invisible until the head
	// rename succeeds, so a failure here leaves only harmless orphans.
	for _, e := range resolved {
		b, err := json.MarshalIndent(e, "", "  ")
		if err != nil {
			return Batch{}, false, err
		}
		path := filepath.Join(s.root, safe(e.ComponentID), fmt.Sprintf("%020d.json", e.Revision))
		if err := writeAtomic(path, append(b, '\n')); err != nil {
			return Batch{}, false, err
		}
	}
	if err := s.writeBatchUnlocked(batch); err != nil {
		return Batch{}, false, err
	}
	next := Head{BatchID: id, RegistryGeneration: req.RegistryGeneration, Revisions: revisions, UpdatedAt: batch.CommittedAt}
	if err := s.writeHeadUnlocked(next); err != nil {
		return Batch{}, false, err
	}
	// Best effort: if this write fails the head check on retry still recovers
	// the committed batch without doubling revisions.
	_ = s.writeBatchReceiptUnlocked(batchReceipt{Key: req.Key, ContentDigest: contentDigest, BatchID: id})
	return batch, false, nil
}

// Batch returns a committed batch manifest by identity.
func (s *Store) Batch(id string) (Batch, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.batchUnlocked(id)
}

// Head exposes the current visibility pointer. ok is false when no batch has
// been committed yet, which is the legacy per-component publication mode.
func (s *Store) Head() (Head, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	h, err := s.headUnlocked()
	if os.IsNotExist(err) {
		return Head{}, false, nil
	}
	if err != nil {
		return Head{}, false, err
	}
	return h, true, nil
}

func (s *Store) headPath() string { return filepath.Join(s.root, "head.json") }
func (s *Store) headUnlocked() (Head, error) {
	b, err := os.ReadFile(s.headPath())
	if err != nil {
		return Head{}, err
	}
	var h Head
	if err := json.Unmarshal(b, &h); err != nil {
		return Head{}, err
	}
	if h.Revisions == nil {
		h.Revisions = map[string]uint64{}
	}
	return h, nil
}

func (s *Store) writeHeadUnlocked(h Head) error {
	b, err := json.MarshalIndent(h, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomic(s.headPath(), append(b, '\n'))
}

func (s *Store) batchPath(id string) string {
	return filepath.Join(s.root, "batches", id+".json")
}

func (s *Store) batchUnlocked(id string) (Batch, error) {
	b, err := os.ReadFile(s.batchPath(id))
	if err != nil {
		return Batch{}, err
	}
	var batch Batch
	if err := json.Unmarshal(b, &batch); err != nil {
		return Batch{}, err
	}
	if batch.ID != id {
		return Batch{}, fmt.Errorf("stored batch identity %s differs from %s", batch.ID, id)
	}
	return batch, nil
}

func (s *Store) writeBatchUnlocked(batch Batch) error {
	b, err := json.MarshalIndent(batch, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomic(s.batchPath(batch.ID), append(b, '\n'))
}

func (s *Store) receiptPath(key string) string {
	sum := sha256.Sum256([]byte(key))
	return filepath.Join(s.root, "batch-receipts", hex.EncodeToString(sum[:])+".json")
}

func (s *Store) readBatchReceiptUnlocked(key string) (batchReceipt, error) {
	b, err := os.ReadFile(s.receiptPath(key))
	if err != nil {
		return batchReceipt{}, err
	}
	var receipt batchReceipt
	if err := json.Unmarshal(b, &receipt); err != nil {
		return batchReceipt{}, err
	}
	if receipt.Key != key {
		return batchReceipt{}, errors.New("batch receipt key mismatch")
	}
	return receipt, nil
}

func (s *Store) writeBatchReceiptUnlocked(receipt batchReceipt) error {
	b, err := json.MarshalIndent(receipt, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomic(s.receiptPath(receipt.Key), append(b, '\n'))
}

func batchIdentity(key, contentDigest string) string {
	sum := sha256.Sum256([]byte("restoreclock/batch\x00" + key + "\x00" + contentDigest))
	return hex.EncodeToString(sum[:])
}

// batchContentDigest is independent of wall-clock collection time. A retry
// that only refreshes CollectedAt is the same batch, while changed payload
// identity, revision, generation or barriers produce a conflict.
func batchContentDigest(components []ComponentEvidence) (string, error) {
	contents := make([]batchContentComponent, 0, len(components))
	for _, e := range components {
		c := batchContentComponent{ComponentID: e.ComponentID, RegistryGeneration: e.RegistryGeneration, Revision: e.Revision,
			Snapshot: e.Snapshot, Segments: append([]Segment(nil), e.Segments...), Barriers: append([]BarrierMark(nil), e.Barriers...),
			Revoked: e.Revoked, RevokeReason: e.RevokeReason}
		sort.Slice(c.Segments, func(i, j int) bool {
			if c.Segments[i].FirstSeq == c.Segments[j].FirstSeq {
				return c.Segments[i].ID < c.Segments[j].ID
			}
			return c.Segments[i].FirstSeq < c.Segments[j].FirstSeq
		})
		sort.Slice(c.Barriers, func(i, j int) bool {
			if c.Barriers[i].At.Equal(c.Barriers[j].At) {
				if c.Barriers[i].TxID == c.Barriers[j].TxID {
					return c.Barriers[i].Component < c.Barriers[j].Component
				}
				return c.Barriers[i].TxID < c.Barriers[j].TxID
			}
			return c.Barriers[i].At.Before(c.Barriers[j].At)
		})
		contents = append(contents, c)
	}
	sort.Slice(contents, func(i, j int) bool { return contents[i].ComponentID < contents[j].ComponentID })
	b, err := json.Marshal(batchContent{Components: contents})
	if err != nil {
		return "", err
	}
	return DigestBytes(b), nil
}

// EvidenceSetIdentity names a visible evidence set when it did not arrive as
// one batch. Plans always carry an identity, even for legacy per-component
// publication.
func EvidenceSetIdentity(all map[string]ComponentEvidence) (string, error) {
	identities := make(map[string]string, len(all))
	for component, e := range all {
		identity, err := e.Identity()
		if err != nil {
			return "", err
		}
		identities[component] = identity
	}
	return IdentitiesSetIdentity(identities), nil
}

// IdentitiesSetIdentity is the graph-order-independent digest of the exact
// evidence revisions a plan was built from.
func IdentitiesSetIdentity(identities map[string]string) string {
	type entry struct {
		ComponentID string `json:"component_id"`
		Identity    string `json:"identity"`
	}
	entries := make([]entry, 0, len(identities))
	for component, identity := range identities {
		entries = append(entries, entry{ComponentID: component, Identity: identity})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].ComponentID < entries[j].ComponentID })
	b, _ := json.Marshal(entries)
	return DigestBytes(b)
}
