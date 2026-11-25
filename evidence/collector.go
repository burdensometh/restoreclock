package evidence

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

type PayloadHeader struct {
	Seq     uint64    `json:"seq"`
	At      time.Time `json:"at"`
	Tx      string    `json:"tx,omitempty"`
	Barrier string    `json:"barrier,omitempty"`
}

type CollectRequest struct {
	ComponentID        string
	RegistryGeneration uint64
	Revision           uint64
	SnapshotPath       string
	SegmentPaths       []string
	Format             int
	CollectedAt        time.Time
}

// CollectLocal inspects actual newline-delimited payload bytes instead of
// trusting caller-provided sequence ranges and hashes. A segment must be
// internally contiguous and every record must carry an RFC3339 timestamp.
func CollectLocal(req CollectRequest) (ComponentEvidence, error) {
	if req.ComponentID == "" || req.RegistryGeneration == 0 || req.Revision == 0 {
		return ComponentEvidence{}, fmt.Errorf("component, registry generation and revision are required")
	}
	if req.Format == 0 {
		req.Format = CurrentFormat
	}
	if req.CollectedAt.IsZero() {
		req.CollectedAt = time.Now().UTC()
	}
	snapInfo, snapDigest, err := inspectPayload(req.SnapshotPath, true)
	if err != nil {
		return ComponentEvidence{}, fmt.Errorf("snapshot: %w", err)
	}
	if len(snapInfo) == 0 {
		return ComponentEvidence{}, fmt.Errorf("snapshot is empty")
	}
	last := snapInfo[len(snapInfo)-1]
	snapshot := Snapshot{ID: shortID(req.ComponentID, req.SnapshotPath, snapDigest), ComponentID: req.ComponentID, Generation: req.RegistryGeneration, At: last.At, LastSeq: last.Seq, Digest: snapDigest, Path: req.SnapshotPath, Format: req.Format}
	segments := []Segment{}
	barriers := marks(req.ComponentID, snapInfo)
	want := last.Seq + 1
	previousTime := last.At
	for _, path := range req.SegmentPaths {
		rows, digest, err := inspectPayload(path, false)
		if err != nil {
			return ComponentEvidence{}, fmt.Errorf("segment %s: %w", path, err)
		}
		if len(rows) == 0 {
			return ComponentEvidence{}, fmt.Errorf("segment %s is empty", path)
		}
		if rows[0].Seq != want {
			return ComponentEvidence{}, fmt.Errorf("segment %s starts at %d, want %d", path, rows[0].Seq, want)
		}
		if rows[0].At.Before(previousTime) {
			return ComponentEvidence{}, fmt.Errorf("segment %s moves time backwards", path)
		}
		tail := rows[len(rows)-1]
		segments = append(segments, Segment{ID: shortID(req.ComponentID, path, digest), ComponentID: req.ComponentID, Generation: req.RegistryGeneration, From: rows[0].At, Through: tail.At, FirstSeq: rows[0].Seq, LastSeq: tail.Seq, Digest: digest, Path: path, Format: req.Format})
		barriers = append(barriers, marks(req.ComponentID, rows)...)
		want = tail.Seq + 1
		previousTime = tail.At
	}
	e := ComponentEvidence{ComponentID: req.ComponentID, RegistryGeneration: req.RegistryGeneration, Revision: req.Revision, Snapshot: snapshot, Segments: segments, Barriers: barriers, CollectedAt: req.CollectedAt}
	return e, e.Validate()
}

func inspectPayload(path string, snapshot bool) ([]PayloadHeader, string, error) {
	b, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, "", err
	}
	scan := bufio.NewScanner(bytes.NewReader(b))
	scan.Buffer(make([]byte, 64*1024), 8*1024*1024)
	rows := []PayloadHeader{}
	line := 0
	for scan.Scan() {
		line++
		if len(bytes.TrimSpace(scan.Bytes())) == 0 {
			continue
		}
		var h PayloadHeader
		if err := json.Unmarshal(scan.Bytes(), &h); err != nil {
			return nil, "", fmt.Errorf("line %d: %w", line, err)
		}
		if h.Seq == 0 || h.At.IsZero() {
			return nil, "", fmt.Errorf("line %d lacks sequence or timestamp", line)
		}
		if len(rows) > 0 {
			prev := rows[len(rows)-1]
			if h.Seq != prev.Seq+1 {
				return nil, "", fmt.Errorf("line %d sequence %d follows %d", line, h.Seq, prev.Seq)
			}
			if h.At.Before(prev.At) {
				return nil, "", fmt.Errorf("line %d timestamp regresses", line)
			}
		}
		rows = append(rows, h)
	}
	if err := scan.Err(); err != nil {
		return nil, "", err
	}
	if snapshot {
		sort.SliceStable(rows, func(i, j int) bool { return rows[i].Seq < rows[j].Seq })
	}
	return rows, DigestBytes(b), nil
}

func marks(component string, rows []PayloadHeader) []BarrierMark {
	out := []BarrierMark{}
	for _, h := range rows {
		if h.Barrier != "" && h.Tx != "" {
			out = append(out, BarrierMark{BarrierID: h.Barrier, TxID: h.Tx, At: h.At, Component: component})
		}
	}
	return out
}
func shortID(component, path, digest string) string {
	base := filepath.Base(path)
	if len(digest) > 12 {
		digest = digest[:12]
	}
	return component + "-" + base + "-" + digest
}
