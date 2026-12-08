package restoreclock_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"restoreclock/evidence"
	"restoreclock/planner"
	"restoreclock/readback"
	"restoreclock/restore"
	"restoreclock/verify"
)

var baseT2 = time.Date(2026, 11, 30, 0, 2, 0, 0, time.UTC)

// buildExtendedFixture appends segments l3/l4 (seqs 4..5) to every component
// of the standard three-segment fixture, returning the new evidence revision
// and the latest boundary time.
func buildExtendedFixture(t *testing.T, root string, base map[string]evidence.ComponentEvidence) (map[string]evidence.ComponentEvidence, time.Time) {
	t.Helper()
	t3 := baseT2.Add(time.Minute)
	t4 := t3.Add(time.Minute)
	more := map[string][][]record{
		"accounts": {{{Type: "account", Op: "put", Key: "a1", ID: "a1", Seq: 4, Tx: "tx3", Balance: 150}}, {{Type: "account", Op: "put", Key: "a2", ID: "a2", Seq: 5, Tx: "tx4", Balance: 25}}},
		"ledger":   {{{Type: "ledger", Op: "put", Key: "e4", ID: "e4", AccountID: "a1", Seq: 4, Tx: "tx3", Delta: 30}}, {{Type: "ledger", Op: "put", Key: "e5", ID: "e5", AccountID: "a2", Seq: 5, Tx: "tx4", Delta: 25}}},
		"catalog":  {{{Type: "catalog", Op: "put", Key: "c1", ID: "c1", OwnerID: "a1", Seq: 4, Tx: "tx3", Version: 4}}, {{Type: "catalog", Op: "put", Key: "c2", ID: "c2", OwnerID: "a2", Seq: 5, Tx: "tx4", Version: 1}}},
	}
	out := map[string]evidence.ComponentEvidence{}
	for _, id := range []string{"accounts", "ledger", "catalog"} {
		var paths []string
		var digests []string
		for i, set := range more[id] {
			var b []byte
			for _, r := range set {
				b = append(b, line(t, r)...)
			}
			p := filepath.Join(root, "payloads", fmt.Sprintf("%s-ext-%d.ndjson", id, i))
			paths = append(paths, p)
			digests = append(digests, write(t, p, b))
		}
		e := base[id]
		e.Revision = 2
		e.CollectedAt = t4
		e.Segments = append(append([]evidence.Segment(nil), e.Segments...),
			evidence.Segment{ID: id + "-l3", ComponentID: id, Generation: 1, From: baseT2, Through: t3, FirstSeq: 4, LastSeq: 4, Digest: digests[0], Path: paths[0], Format: 2},
			evidence.Segment{ID: id + "-l4", ComponentID: id, Generation: 1, From: t3, Through: t4, FirstSeq: 5, LastSeq: 5, Digest: digests[1], Path: paths[1], Format: 2},
		)
		e.Barriers = append(append([]evidence.BarrierMark(nil), e.Barriers...),
			evidence.BarrierMark{BarrierID: "business", TxID: "tx3", At: t3, Component: id},
			evidence.BarrierMark{BarrierID: "business", TxID: "tx4", At: t4, Component: id},
		)
		if err := e.Validate(); err != nil {
			t.Fatalf("extended evidence %s: %v", id, err)
		}
		out[id] = e
	}
	return out, t4
}

func TestIncrementalExtensionEndToEnd(t *testing.T) {
	root := t.TempDir()
	reg, all, t2 := buildFixture(t, root)
	clock := &fixedClock{t: t2}
	ctx := context.Background()

	// Base run: restore through the original safety cut and verify it.
	basePlan, err := planner.New(clock).Build(reg, all)
	if err != nil {
		t.Fatal(err)
	}
	journal := restore.NewJournal(filepath.Join(root, "runs"))
	engine := restore.New(journal, nil, clock)
	baseRun, err := engine.Start(ctx, "drill-base", basePlan)
	if err != nil {
		t.Fatal(err)
	}
	baseView, err := readback.New(clock).Read(baseRun, basePlan)
	if err != nil {
		t.Fatal(err)
	}
	baseReport, err := verify.New(clock).Verify(reg, basePlan, baseRun, baseView)
	if err != nil || !baseReport.Passed {
		t.Fatalf("base verify: %+v %v", baseReport, err)
	}
	baseRun, err = engine.MarkVerified(baseRun.ID, baseReport.ID)
	if err != nil {
		t.Fatal(err)
	}

	// New evidence arrives; plan the later cut from the same registry.
	extended, t4 := buildExtendedFixture(t, root, all)
	nextPlan, err := planner.New(clock).Build(reg, extended)
	if err != nil {
		t.Fatal(err)
	}
	if !nextPlan.Cut.Equal(t4) {
		t.Fatalf("new cut=%s want=%s", nextPlan.Cut, t4)
	}

	extRun, err := engine.Extend(ctx, "drill-extend", basePlan, nextPlan, baseRun)
	if err != nil {
		t.Fatalf("extend: %v", err)
	}
	if extRun.BaseRunID != baseRun.ID || extRun.PlanID != nextPlan.ID {
		t.Fatalf("extension identity wrong: %+v", extRun)
	}
	extView, err := readback.New(clock).Read(extRun, nextPlan)
	if err != nil {
		t.Fatal(err)
	}
	extReport, err := verify.New(clock).Verify(reg, nextPlan, extRun, extView)
	if err != nil || !extReport.Passed {
		t.Fatalf("extension verify failed: %+v %v", extReport, err)
	}

	// Oracle: full replay from the original snapshot to the new cut must
	// produce the exact same component bytes as the incremental extension.
	fullRun, err := restore.New(restore.NewJournal(filepath.Join(root, "full")), nil, clock).Start(ctx, "full", nextPlan)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range reg.ActiveIDs() {
		a, _ := os.ReadFile(filepath.Join(extRun.Root, "components", id+".ndjson"))
		b, _ := os.ReadFile(filepath.Join(fullRun.Root, "components", id+".ndjson"))
		if string(a) != string(b) {
			t.Fatalf("%s: extension differs from full replay", id)
		}
	}

	// Semantic change comparison between the two verified cut states.
	diffs := readback.Compare(baseView, extView)
	kinds := map[string]int{}
	for _, d := range diffs {
		kinds[d.Kind+":"+d.Key]++
	}
	if kinds["account:a2"] != 1 || kinds["ledger:e4"] != 1 || kinds["ledger:e5"] != 1 || kinds["catalog:c2"] != 1 {
		t.Fatalf("unexpected change set: %+v", diffs)
	}
	if extView.Accounts["a1"].Balance != 150 {
		t.Fatalf("a1 balance=%d", extView.Accounts["a1"].Balance)
	}
	// Base run stays exactly as it was.
	persisted, err := journal.Load(baseRun.ID)
	if err != nil {
		t.Fatal(err)
	}
	if persisted.Status != restore.Verified {
		t.Fatalf("base run status=%s", persisted.Status)
	}
}

func TestExtensionRejectsWhenEvidenceHistoryChanges(t *testing.T) {
	root := t.TempDir()
	reg, all, t2 := buildFixture(t, root)
	clock := &fixedClock{t: t2}
	ctx := context.Background()
	basePlan, err := planner.New(clock).Build(reg, all)
	if err != nil {
		t.Fatal(err)
	}
	engine := restore.New(restore.NewJournal(filepath.Join(root, "runs")), nil, clock)
	baseRun, err := engine.Start(ctx, "base", basePlan)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = engine.MarkVerified(baseRun.ID, "verify-base"); err != nil {
		t.Fatal(err)
	}
	extended, _ := buildExtendedFixture(t, root, all)
	nextPlan, err := planner.New(clock).Build(reg, extended)
	if err != nil {
		t.Fatal(err)
	}
	// Rewrite a base-era segment digest: the shared prefix no longer matches.
	tampered := nextPlan
	sel := tampered.Selections["accounts"]
	sel.Segments[0].Digest = "0000000000000000000000000000000000000000000000000000000000000000"
	tampered.Selections["accounts"] = sel
	if _, err = engine.Extend(ctx, "bad", basePlan, tampered, baseRun); err == nil {
		t.Fatal("extension accepted changed base history")
	}
}
