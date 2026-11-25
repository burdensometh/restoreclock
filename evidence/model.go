package evidence

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"
)

const CurrentFormat = 2

type Snapshot struct {
	ID          string    `json:"id"`
	ComponentID string    `json:"component_id"`
	Generation  uint64    `json:"generation"`
	At          time.Time `json:"at"`
	LastSeq     uint64    `json:"last_seq"`
	Digest      string    `json:"digest"`
	Path        string    `json:"path"`
	Format      int       `json:"format"`
}

type Segment struct {
	ID          string    `json:"id"`
	ComponentID string    `json:"component_id"`
	Generation  uint64    `json:"generation"`
	From        time.Time `json:"from"`
	Through     time.Time `json:"through"`
	FirstSeq    uint64    `json:"first_seq"`
	LastSeq     uint64    `json:"last_seq"`
	Digest      string    `json:"digest"`
	Path        string    `json:"path"`
	Format      int       `json:"format"`
}

type BarrierMark struct {
	BarrierID string    `json:"barrier_id"`
	TxID      string    `json:"tx_id"`
	At        time.Time `json:"at"`
	Component string    `json:"component"`
}

type ComponentEvidence struct {
	ComponentID        string        `json:"component_id"`
	RegistryGeneration uint64        `json:"registry_generation"`
	Revision           uint64        `json:"revision"`
	Snapshot           Snapshot      `json:"snapshot"`
	Segments           []Segment     `json:"segments,omitempty"`
	Barriers           []BarrierMark `json:"barriers,omitempty"`
	CollectedAt        time.Time     `json:"collected_at"`
	Revoked            bool          `json:"revoked,omitempty"`
	RevokeReason       string        `json:"revoke_reason,omitempty"`
}

type Selection struct {
	ComponentID string    `json:"component_id"`
	Revision    uint64    `json:"revision"`
	Snapshot    Snapshot  `json:"snapshot"`
	Segments    []Segment `json:"segments"`
	Through     time.Time `json:"through"`
	LastSeq     uint64    `json:"last_seq"`
}

func DigestBytes(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func (e ComponentEvidence) Identity() (string, error) {
	copyE := e
	sort.Slice(copyE.Segments, func(i, j int) bool {
		if copyE.Segments[i].FirstSeq == copyE.Segments[j].FirstSeq {
			return copyE.Segments[i].ID < copyE.Segments[j].ID
		}
		return copyE.Segments[i].FirstSeq < copyE.Segments[j].FirstSeq
	})
	sort.Slice(copyE.Barriers, func(i, j int) bool {
		if copyE.Barriers[i].At.Equal(copyE.Barriers[j].At) {
			if copyE.Barriers[i].TxID == copyE.Barriers[j].TxID {
				return copyE.Barriers[i].Component < copyE.Barriers[j].Component
			}
			return copyE.Barriers[i].TxID < copyE.Barriers[j].TxID
		}
		return copyE.Barriers[i].At.Before(copyE.Barriers[j].At)
	})
	b, err := json.Marshal(copyE)
	if err != nil {
		return "", err
	}
	return DigestBytes(b), nil
}

func (e ComponentEvidence) Validate() error {
	if e.ComponentID == "" || e.Snapshot.ComponentID != e.ComponentID {
		return errors.New("evidence component does not match snapshot")
	}
	if e.RegistryGeneration == 0 || e.Revision == 0 {
		return errors.New("registry generation and evidence revision are required")
	}
	if e.Snapshot.ID == "" || e.Snapshot.Path == "" || e.Snapshot.Digest == "" {
		return errors.New("snapshot identity, path and digest are required")
	}
	if e.Snapshot.Format < 1 || e.Snapshot.Format > CurrentFormat {
		return fmt.Errorf("unsupported snapshot format %d", e.Snapshot.Format)
	}
	if e.Snapshot.Generation != e.RegistryGeneration {
		return fmt.Errorf("snapshot generation %d differs from registry %d", e.Snapshot.Generation, e.RegistryGeneration)
	}
	segments := append([]Segment(nil), e.Segments...)
	sort.Slice(segments, func(i, j int) bool { return segments[i].FirstSeq < segments[j].FirstSeq })
	want := e.Snapshot.LastSeq + 1
	lastTime := e.Snapshot.At
	for _, s := range segments {
		if s.ComponentID != e.ComponentID || s.Generation != e.RegistryGeneration {
			return fmt.Errorf("segment %s belongs to another component generation", s.ID)
		}
		if s.ID == "" || s.Path == "" || s.Digest == "" || s.Format < 1 || s.Format > CurrentFormat {
			return fmt.Errorf("segment %s has incomplete identity", s.ID)
		}
		if s.FirstSeq != want || s.LastSeq < s.FirstSeq {
			return fmt.Errorf("segment %s breaks sequence continuity: want %d got %d..%d", s.ID, want, s.FirstSeq, s.LastSeq)
		}
		if s.From.Before(lastTime) || s.Through.Before(s.From) {
			return fmt.Errorf("segment %s breaks time continuity", s.ID)
		}
		want = s.LastSeq + 1
		lastTime = s.Through
	}
	return nil
}

// SelectThrough returns a continuous snapshot-and-segment prefix reaching cut.
func (e ComponentEvidence) SelectThrough(cut time.Time) (Selection, error) {
	if err := e.Validate(); err != nil {
		return Selection{}, err
	}
	if e.Revoked {
		return Selection{}, fmt.Errorf("evidence revision %d revoked: %s", e.Revision, e.RevokeReason)
	}
	if cut.Before(e.Snapshot.At) {
		return Selection{}, fmt.Errorf("snapshot begins after cut")
	}
	selection := Selection{ComponentID: e.ComponentID, Revision: e.Revision, Snapshot: e.Snapshot, Through: e.Snapshot.At, LastSeq: e.Snapshot.LastSeq}
	segments := append([]Segment(nil), e.Segments...)
	sort.Slice(segments, func(i, j int) bool { return segments[i].FirstSeq < segments[j].FirstSeq })
	for _, seg := range segments {
		if seg.Through.After(cut) {
			break
		}
		selection.Segments = append(selection.Segments, seg)
		selection.Through = seg.Through
		selection.LastSeq = seg.LastSeq
	}
	if selection.Through.Before(cut) {
		return Selection{}, fmt.Errorf("continuous evidence ends at %s before cut %s", selection.Through.Format(time.RFC3339Nano), cut.Format(time.RFC3339Nano))
	}
	return selection, nil
}

func (e ComponentEvidence) CoverageTimes() []time.Time {
	if e.Revoked {
		return nil
	}
	times := []time.Time{e.Snapshot.At}
	segments := append([]Segment(nil), e.Segments...)
	sort.Slice(segments, func(i, j int) bool { return segments[i].FirstSeq < segments[j].FirstSeq })
	want := e.Snapshot.LastSeq + 1
	for _, s := range segments {
		if s.FirstSeq != want {
			break
		}
		times = append(times, s.Through)
		want = s.LastSeq + 1
	}
	return times
}
