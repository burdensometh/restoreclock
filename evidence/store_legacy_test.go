package evidence

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// A v1 revision file must be readable for lineage (migration, revocation)
// and the store must accept the next native revision on top of it.
func TestStoreReadsLegacyRevisionAndWritesNext(t *testing.T) {
	root := t.TempDir()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	snap := []byte("{\"seq\":1,\"at\":\"2026-01-01T00:00:00Z\",\"key\":\"a\"}\n")
	sp := filepath.Join(root, "snap.ndjson")
	if err := os.WriteFile(sp, snap, 0o644); err != nil {
		t.Fatal(err)
	}
	legacy := LegacyV1{Format: 1, Component: "accounts", Generation: 1, Revision: 4, SnapshotID: "s0",
		SnapshotAt: t0.UTC().Format(time.RFC3339Nano), Path: sp, SHA256: DigestBytes(snap),
		Through: t0.Add(5 * time.Minute).UTC().Format(time.RFC3339Nano), Sequence: 9}
	b, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "store", "accounts")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("%020d.json", 4)), append(b, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}

	store := NewStore(filepath.Join(root, "store"))
	latest, err := store.Latest("accounts")
	if err != nil {
		t.Fatal(err)
	}
	if latest.Revision != 4 || !latest.LegacyFormat() {
		t.Fatalf("latest=%+v", latest)
	}
	if latest.Snapshot.LastSeq != 9 {
		t.Fatalf("declared sequence lost: %+v", latest.Snapshot)
	}

	seg := []byte("{\"seq\":2,\"at\":\"2026-01-01T00:01:00Z\",\"key\":\"a\"}\n")
	lp := filepath.Join(root, "seg.ndjson")
	if err := os.WriteFile(lp, seg, 0o644); err != nil {
		t.Fatal(err)
	}
	next, err := CollectLocal(CollectRequest{ComponentID: "accounts", RegistryGeneration: 2, Revision: 5,
		SnapshotPath: sp, SegmentPaths: []string{lp}, Format: 2, CollectedAt: t0})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(4, next); err != nil {
		t.Fatal(err)
	}
	got, err := store.Latest("accounts")
	if err != nil {
		t.Fatal(err)
	}
	if got.Revision != 5 || got.LegacyFormat() || got.RegistryGeneration != 2 {
		t.Fatalf("got=%+v", got)
	}
	if err := store.Put(4, next); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("expected revision conflict, got %v", err)
	}
}
