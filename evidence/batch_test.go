package evidence

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"
)

func batchMember(t *testing.T, root, id string, generation, revision uint64, value string) ComponentEvidence {
	t.Helper()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	snap := []byte("{\"seq\":1,\"at\":\"2026-01-01T00:00:00Z\",\"key\":\"" + value + "\"}\n")
	sp := filepath.Join(root, id+"-snapshot-"+value)
	if err := os.WriteFile(sp, snap, 0o644); err != nil {
		t.Fatal(err)
	}
	return ComponentEvidence{ComponentID: id, RegistryGeneration: generation, Revision: revision, CollectedAt: t0,
		Snapshot: Snapshot{ID: id + "-" + value, ComponentID: id, Generation: generation, At: t0, LastSeq: 1, Digest: DigestBytes(snap), Path: sp, Format: 2}}
}

func batchFixture(t *testing.T, root, value string) []ComponentEvidence {
	t.Helper()
	return []ComponentEvidence{
		batchMember(t, root, "accounts", 1, 0, value),
		batchMember(t, root, "ledger", 1, 0, value),
		batchMember(t, root, "catalog", 1, 0, value),
	}
}

func TestBatchCommitIsAllOrNothing(t *testing.T) {
	root := t.TempDir()
	store := NewStore(root)
	first := batchFixture(t, root, "one")
	batch, reused, err := store.CommitBatch(BatchRequest{Key: "collect-1", RegistryGeneration: 1, Components: first})
	if err != nil {
		t.Fatal(err)
	}
	if reused {
		t.Fatal("fresh batch reported reuse")
	}
	if batch.ID == "" {
		t.Fatal("batch identity empty")
	}
	for _, id := range []string{"accounts", "ledger", "catalog"} {
		e, err := store.Latest(id)
		if err != nil {
			t.Fatal(err)
		}
		if e.Revision != 1 {
			t.Fatalf("%s revision=%d", id, e.Revision)
		}
	}
	// One member's bytes are changed after collection: the entire second batch
	// must be rejected and every old revision must remain visible.
	second := batchFixture(t, root, "two")
	if err := os.WriteFile(second[0].Snapshot.Path, []byte("tampered\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err = store.CommitBatch(BatchRequest{Key: "collect-2", RegistryGeneration: 1, Components: second}); err == nil {
		t.Fatal("batch with tampered payload accepted")
	}
	for _, id := range []string{"accounts", "ledger", "catalog"} {
		e, err := store.Latest(id)
		if err != nil {
			t.Fatal(err)
		}
		if e.Revision != 1 {
			t.Fatalf("%s advanced to revision %d after failed batch", id, e.Revision)
		}
	}
	if head, ok, err := store.Head(); err != nil || !ok || head.BatchID != batch.ID {
		t.Fatalf("head=%+v ok=%v err=%v", head, ok, err)
	}
}

func TestBatchRetryDoesNotDuplicateRevisionAndConflictIsDetected(t *testing.T) {
	root := t.TempDir()
	store := NewStore(root)
	req := BatchRequest{Key: "collect-1", RegistryGeneration: 1, Components: batchFixture(t, root, "one")}
	batch, reused, err := store.CommitBatch(req)
	if err != nil {
		t.Fatal(err)
	}
	if reused {
		t.Fatal("fresh batch reported reuse")
	}
	// Retrying the same key with the same content - even with a different
	// CollectedAt - returns the original batch and never bumps revisions.
	retry, reused, err := store.CommitBatch(BatchRequest{Key: req.Key, RegistryGeneration: req.RegistryGeneration, Components: req.Components, CollectedAt: req.Components[0].CollectedAt.Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if !reused || retry.ID != batch.ID {
		t.Fatalf("retry=%+v reused=%v err=%v", retry, reused, err)
	}
	for _, id := range []string{"accounts", "ledger", "catalog"} {
		e, err := store.Latest(id)
		if err != nil {
			t.Fatal(err)
		}
		if e.Revision != 1 {
			t.Fatalf("%s revision=%d after retry", id, e.Revision)
		}
	}
	// Same key, different evidence content must conflict instead of creating a
	// second batch or silently overwriting the first.
	other := batchFixture(t, root, "different")
	if _, _, err = store.CommitBatch(BatchRequest{Key: req.Key, RegistryGeneration: 1, Components: other}); !errors.Is(err, ErrBatchConflict) {
		t.Fatalf("got %v, want ErrBatchConflict", err)
	}
}

func TestBatchGenerationCannotLeaveMemberBehind(t *testing.T) {
	root := t.TempDir()
	store := NewStore(root)
	if _, _, err := store.CommitBatch(BatchRequest{Key: "c1", RegistryGeneration: 1, Components: batchFixture(t, root, "one")}); err != nil {
		t.Fatal(err)
	}
	// A generation-2 batch that names only accounts would leave ledger and
	// catalog at generation 1, a view the planner must reject. The store
	// refuses to publish it at all.
	replacement := []ComponentEvidence{batchMember(t, root, "accounts", 2, 0, "two")}
	if _, _, err := store.CommitBatch(BatchRequest{Key: "c2", RegistryGeneration: 2, Components: replacement}); !errors.Is(err, ErrBatchGeneration) {
		t.Fatalf("got %v, want ErrBatchGeneration", err)
	}
	for _, id := range []string{"accounts", "ledger", "catalog"} {
		e, err := store.Latest(id)
		if err != nil {
			t.Fatal(err)
		}
		if e.Revision != 1 || e.RegistryGeneration != 1 {
			t.Fatalf("%s revision=%d generation=%d", id, e.Revision, e.RegistryGeneration)
		}
	}
}

func TestBatchVisibilityIsAtomicForConcurrentReaders(t *testing.T) {
	root := t.TempDir()
	store := NewStore(root)
	if _, _, err := store.CommitBatch(BatchRequest{Key: "c1", RegistryGeneration: 1, Components: batchFixture(t, root, "one")}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	bad := []string{}
	stop := make(chan struct{})
	// Readers must observe either the entire first batch or the entire second
	// batch, never a mixture.
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				all, err := store.LatestAll([]string{"accounts", "ledger", "catalog"})
				if err != nil {
					mu.Lock()
					bad = append(bad, err.Error())
					mu.Unlock()
					return
				}
				revs := []uint64{all["accounts"].Revision, all["ledger"].Revision, all["catalog"].Revision}
				if !(reflect.DeepEqual(revs, []uint64{1, 1, 1}) || reflect.DeepEqual(revs, []uint64{2, 2, 2})) {
					mu.Lock()
					bad = append(bad, "mixed revisions visible")
					mu.Unlock()
					return
				}
			}
		}()
	}
	if _, _, err := store.CommitBatch(BatchRequest{Key: "c2", RegistryGeneration: 1, Components: batchFixture(t, root, "two")}); err != nil {
		t.Fatal(err)
	}
	close(stop)
	wg.Wait()
	if len(bad) > 0 {
		t.Fatalf("readers saw inconsistent state: %v", bad)
	}
	for _, id := range []string{"accounts", "ledger", "catalog"} {
		e, err := store.Latest(id)
		if err != nil {
			t.Fatal(err)
		}
		if e.Revision != 2 {
			t.Fatalf("%s revision=%d", id, e.Revision)
		}
	}
}
