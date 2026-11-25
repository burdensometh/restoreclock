package evidence

import (
	"encoding/json"
	"fmt"
	"time"
)

type LegacyV1 struct {
	Format     int    `json:"format"`
	Component  string `json:"component"`
	Generation uint64 `json:"generation"`
	Revision   uint64 `json:"revision"`
	SnapshotID string `json:"snapshot_id"`
	SnapshotAt string `json:"snapshot_at"`
	Path       string `json:"path"`
	SHA256     string `json:"sha256"`
	Through    string `json:"through"`
	Sequence   uint64 `json:"sequence"`
}

func EncodeLegacyV1(e ComponentEvidence) ([]byte, error) {
	if err := e.Validate(); err != nil {
		return nil, err
	}
	through := e.Snapshot.At
	seq := e.Snapshot.LastSeq
	if len(e.Segments) > 0 {
		last := e.Segments[len(e.Segments)-1]
		through, seq = last.Through, last.LastSeq
	}
	v := LegacyV1{Format: 1, Component: e.ComponentID, Generation: e.RegistryGeneration, Revision: e.Revision,
		SnapshotID: e.Snapshot.ID, SnapshotAt: e.Snapshot.At.UTC().Format(time.RFC3339Nano), Path: e.Snapshot.Path,
		SHA256: e.Snapshot.Digest, Through: through.UTC().Format(time.RFC3339Nano), Sequence: seq}
	b, err := json.MarshalIndent(v, "", "  ")
	return append(b, '\n'), err
}

func DecodeLegacyV1(b []byte) (ComponentEvidence, error) {
	var v LegacyV1
	if err := json.Unmarshal(b, &v); err != nil {
		return ComponentEvidence{}, err
	}
	if v.Format != 1 {
		return ComponentEvidence{}, fmt.Errorf("not evidence v1")
	}
	at, err := time.Parse(time.RFC3339Nano, v.SnapshotAt)
	if err != nil {
		return ComponentEvidence{}, err
	}
	through, err := time.Parse(time.RFC3339Nano, v.Through)
	if err != nil {
		return ComponentEvidence{}, err
	}
	e := ComponentEvidence{ComponentID: v.Component, RegistryGeneration: v.Generation, Revision: v.Revision, CollectedAt: at,
		Snapshot: Snapshot{ID: v.SnapshotID, ComponentID: v.Component, Generation: v.Generation, At: at, LastSeq: v.Sequence,
			Digest: v.SHA256, Path: v.Path, Format: 1}}
	if through.After(at) {
		// V1 did not preserve segment boundaries. Keep the declared coverage as
		// one virtual segment; callers must still verify the referenced bytes.
		e.Segments = []Segment{{ID: "legacy-tail", ComponentID: v.Component, Generation: v.Generation, From: at,
			Through: through, FirstSeq: v.Sequence + 1, LastSeq: v.Sequence + 1, Digest: v.SHA256, Path: v.Path, Format: 1}}
	}
	return e, nil
}
