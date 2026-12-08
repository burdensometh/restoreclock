package restoreclock_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"restoreclock/evidence"
	"restoreclock/planner"
	"restoreclock/readback"
	"restoreclock/restore"
	"restoreclock/source"
	"restoreclock/verify"
)

func batchMembers(t *testing.T, all map[string]evidence.ComponentEvidence) []evidence.ComponentEvidence {
	t.Helper()
	out := []evidence.ComponentEvidence{}
	for _, id := range []string{"accounts", "ledger", "catalog"} {
		e := all[id]
		e.Revision = 0
		out = append(out, e)
	}
	return out
}

func TestBatchFailureKeepsPriorPlanFullyUsable(t *testing.T) {
	root := t.TempDir()
	reg, all, t2 := buildFixture(t, root)
	clock := &fixedClock{t: t2}
	store := evidence.NewStore(filepath.Join(root, "evidence"))
	b1, _, err := store.CommitBatch(evidence.BatchRequest{Key: "collect-1", RegistryGeneration: reg.Generation, Components: batchMembers(t, all)})
	if err != nil {
		t.Fatal(err)
	}
	plan1, err := planner.New(clock).BuildWithBatch(reg, all, b1.ID)
	if err != nil {
		t.Fatal(err)
	}
	// Tamper with a payload that the second batch wants to publish, then fail
	// the commit. The head must keep pointing at batch 1.
	next := buildFixtureCopy(t, root, reg, all)
	if err := os.WriteFile(next["ledger"].Segments[0].Path, []byte("broken\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.CommitBatch(evidence.BatchRequest{Key: "collect-2", RegistryGeneration: reg.Generation, Components: batchMembers(t, next)}); err == nil {
		t.Fatal("tampered batch accepted")
	}
	head, ok, err := store.Head()
	if err != nil || !ok || head.BatchID != b1.ID {
		t.Fatalf("head=%+v ok=%v err=%v", head, ok, err)
	}
	// The old plan must still restore, read back and verify completely.
	engine := restore.New(restore.NewJournal(filepath.Join(root, "runs")), nil, clock)
	run, err := engine.Start(context.Background(), "after-batch-fail", plan1)
	if err != nil {
		t.Fatal(err)
	}
	view, err := readback.New(clock).Read(run, plan1)
	if err != nil {
		t.Fatal(err)
	}
	report, err := verify.New(clock).Verify(reg, plan1, run, view)
	if err != nil || !report.Passed {
		t.Fatalf("report=%+v err=%v", report, err)
	}
	if plan1.EvidenceBatchID != b1.ID {
		t.Fatalf("plan batch=%q want %q", plan1.EvidenceBatchID, b1.ID)
	}
}

func buildFixtureCopy(t *testing.T, root string, reg source.Registry, all map[string]evidence.ComponentEvidence) map[string]evidence.ComponentEvidence {
	t.Helper()
	out := map[string]evidence.ComponentEvidence{}
	for id, e := range all {
		copyE := e
		// Point every member at fresh bytes so the second batch is a real
		// replacement rather than an identical retry.
		for i := range copyE.Segments {
			p := copyE.Segments[i].Path + ".v2"
			b, err := os.ReadFile(copyE.Segments[i].Path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, b, 0o644); err != nil {
				t.Fatal(err)
			}
			copyE.Segments[i].Path = p
			copyE.Segments[i].ID += "-v2"
		}
		out[id] = copyE
	}
	return out
}
