package evidence

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func fixture(t *testing.T, root, id string) ComponentEvidence {
	t.Helper()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	snap := []byte("{\"seq\":1,\"key\":\"a\"}\n")
	seg := []byte("{\"seq\":2,\"key\":\"a\"}\n")
	sp := filepath.Join(root, id+"-snapshot")
	lp := filepath.Join(root, id+"-log")
	if err := os.WriteFile(sp, snap, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(lp, seg, 0o644); err != nil {
		t.Fatal(err)
	}
	return ComponentEvidence{ComponentID: id, RegistryGeneration: 1, Revision: 1, CollectedAt: t0, Snapshot: Snapshot{ID: "s1", ComponentID: id, Generation: 1, At: t0, LastSeq: 1, Digest: DigestBytes(snap), Path: sp, Format: 2}, Segments: []Segment{{ID: "l1", ComponentID: id, Generation: 1, From: t0, Through: t0.Add(time.Minute), FirstSeq: 2, LastSeq: 2, Digest: DigestBytes(seg), Path: lp, Format: 2}}}
}

func TestValidateFindsGapAndTimeRegression(t *testing.T) {
	e := fixture(t, t.TempDir(), "accounts")
	e.Segments[0].FirstSeq = 3
	if err := e.Validate(); err == nil {
		t.Fatal("sequence gap accepted")
	}
	e = fixture(t, t.TempDir(), "accounts")
	e.Segments[0].From = e.Snapshot.At.Add(-time.Second)
	if err := e.Validate(); err == nil {
		t.Fatal("time regression accepted")
	}
}

func TestStoreRechecksBytesAndRevision(t *testing.T) {
	root := t.TempDir()
	e := fixture(t, root, "accounts")
	store := NewStore(filepath.Join(root, "store"))
	if err := store.Put(0, e); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(e.Snapshot.Path, []byte("changed"), 0o644); err != nil {
		t.Fatal(err)
	}
	e.Revision = 2
	if err := store.Put(1, e); err == nil {
		t.Fatal("changed payload accepted")
	}
	latest, err := store.Latest("accounts")
	if err != nil {
		t.Fatal(err)
	}
	if latest.Revision != 1 {
		t.Fatalf("revision=%d", latest.Revision)
	}
}

func TestLegacyEntryProducesStableMaterial(t *testing.T) {
	e := fixture(t, t.TempDir(), "accounts")
	b, err := EncodeLegacyV1(e)
	if err != nil {
		t.Fatal(err)
	}
	old, err := DecodeLegacyV1(b)
	if err != nil {
		t.Fatal(err)
	}
	if old.ComponentID != e.ComponentID || old.RegistryGeneration != e.RegistryGeneration || old.Snapshot.Format != 1 {
		t.Fatalf("unexpected legacy decode: %+v", old)
	}
}

func TestCollectLocalDerivesRangesAndBarrierMarks(t *testing.T) {
	root := t.TempDir()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	snapshot := []byte("{\"seq\":1,\"at\":\"2026-01-01T00:00:00Z\",\"key\":\"a\",\"tx\":\"seed\",\"barrier\":\"business\"}\n")
	segment := []byte("{\"seq\":2,\"at\":\"2026-01-01T00:01:00Z\",\"key\":\"a\",\"tx\":\"tx1\",\"barrier\":\"business\"}\n")
	sp := filepath.Join(root, "snapshot.ndjson")
	lp := filepath.Join(root, "log.ndjson")
	if err := os.WriteFile(sp, snapshot, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(lp, segment, 0o644); err != nil {
		t.Fatal(err)
	}
	e, err := CollectLocal(CollectRequest{ComponentID: "accounts", RegistryGeneration: 1, Revision: 1, SnapshotPath: sp, SegmentPaths: []string{lp}, Format: 2, CollectedAt: t0})
	if err != nil {
		t.Fatal(err)
	}
	if e.Snapshot.LastSeq != 1 || len(e.Segments) != 1 || e.Segments[0].LastSeq != 2 || len(e.Barriers) != 2 {
		t.Fatalf("evidence=%+v", e)
	}
}
