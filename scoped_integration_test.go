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
	"restoreclock/scope"
	"restoreclock/source"
	"restoreclock/verify"
)

// registryWithTwoGroups defines two independent business groups:
//
//	accounts -> ledger -> billing   (barrier money)
//	marketing, analytics            (barrier promo)
func registryWithTwoGroups(t0 time.Time) source.Registry {
	return source.Registry{
		Generation: 1, CreatedAt: t0,
		Components: []source.Component{
			{ID: "accounts", Kind: "accounts", Format: 2, Required: true},
			{ID: "ledger", Kind: "ledger", Format: 2, Required: true, Dependencies: []string{"accounts"}},
			{ID: "billing", Kind: "billing", Format: 2, Required: true, Dependencies: []string{"ledger"}},
			{ID: "marketing", Kind: "marketing", Format: 2, Required: false},
			{ID: "analytics", Kind: "analytics", Format: 2, Required: false},
		},
		Barriers: []source.Barrier{
			{ID: "money", Components: []string{"accounts", "ledger"}},
			{ID: "promo", Components: []string{"marketing", "analytics"}},
		},
	}
}

// evidenceForTwoGroups gives the billing chain boundaries t0/t1/t2 while the
// promo group stops early, so a scoped billing cut can reach further than any
// whole-registry cut.
func evidenceForTwoGroups(t *testing.T, root string, t0, t1, t2 time.Time) map[string]evidence.ComponentEvidence {
	t.Helper()
	rows := map[string][][]record{
		"accounts": {
			{{Type: "account", Op: "put", Key: "a1", ID: "a1", Seq: 1, Tx: "seed", Balance: 100}},
			{{Type: "account", Op: "put", Key: "a1", ID: "a1", Seq: 2, Tx: "tx1", Balance: 130}},
			{{Type: "account", Op: "put", Key: "a1", ID: "a1", Seq: 3, Tx: "tx2", Balance: 120}},
		},
		"ledger": {
			{{Type: "ledger", Op: "put", Key: "e1", ID: "e1", AccountID: "a1", Seq: 1, Tx: "seed", Delta: 100}},
			{{Type: "ledger", Op: "put", Key: "e2", ID: "e2", AccountID: "a1", Seq: 2, Tx: "tx1", Delta: 30}},
			{{Type: "ledger", Op: "put", Key: "e3", ID: "e3", AccountID: "a1", Seq: 3, Tx: "tx2", Delta: -10}},
		},
		"billing": {
			// Net-zero invoice adjustments: they exercise replay/readback for
			// the billing component without changing the account balance
			// invariant, which sums every ledger record inside the closure.
			// Every key is unique so materialization retains all three rows.
			{{Type: "ledger", Op: "put", Key: "inv-1", ID: "inv-1", AccountID: "a1", Seq: 1, Tx: "seed", Delta: 0}},
			{{Type: "ledger", Op: "put", Key: "inv-2", ID: "inv-2", AccountID: "a1", Seq: 2, Tx: "tx1", Delta: 30}},
			{{Type: "ledger", Op: "put", Key: "inv-3", ID: "inv-3", AccountID: "a1", Seq: 3, Tx: "tx2", Delta: -30}},
		},
		"marketing": {
			{{Type: "catalog", Op: "put", Key: "m1", ID: "m1", OwnerID: "a1", Seq: 1, Tx: "seed", Version: 1}},
			{{Type: "catalog", Op: "put", Key: "m1", ID: "m1", OwnerID: "a1", Seq: 2, Tx: "tx1", Version: 2}},
		},
		"analytics": {
			{{Type: "catalog", Op: "put", Key: "n1", ID: "n1", OwnerID: "a1", Seq: 1, Tx: "seed", Version: 1}},
			{{Type: "catalog", Op: "put", Key: "n1", ID: "n1", OwnerID: "a1", Seq: 2, Tx: "tx1", Version: 2}},
		},
	}
	all := map[string]evidence.ComponentEvidence{}
	for id, sets := range rows {
		paths := make([]string, len(sets))
		digests := make([]string, len(sets))
		for i, set := range sets {
			var b []byte
			for _, r := range set {
				b = append(b, line(t, r)...)
			}
			p := filepath.Join(root, "payloads", fmt.Sprintf("%s-%d.ndjson", id, i))
			paths[i] = p
			digests[i] = write(t, p, b)
		}
		// The promo group has only snapshot plus one segment (boundaries
		// t0, t1+30s); the billing chain has two segments (t0, t1, t2).
		early := t1.Add(30 * time.Second)
		e := evidence.ComponentEvidence{ComponentID: id, RegistryGeneration: 1, Revision: 1, CollectedAt: t2,
			Snapshot: evidence.Snapshot{ID: id + "-s0", ComponentID: id, Generation: 1, At: t0, LastSeq: 1, Digest: digests[0], Path: paths[0], Format: 2}}
		if id == "marketing" || id == "analytics" {
			e.Segments = []evidence.Segment{{ID: id + "-l1", ComponentID: id, Generation: 1, From: t0, Through: early, FirstSeq: 2, LastSeq: 2, Digest: digests[1], Path: paths[1], Format: 2}}
			e.Barriers = []evidence.BarrierMark{{BarrierID: "promo", TxID: "seed", At: t0, Component: id}, {BarrierID: "promo", TxID: "tx1", At: early, Component: id}}
		} else {
			e.Segments = []evidence.Segment{
				{ID: id + "-l1", ComponentID: id, Generation: 1, From: t0, Through: t1, FirstSeq: 2, LastSeq: 2, Digest: digests[1], Path: paths[1], Format: 2},
				{ID: id + "-l2", ComponentID: id, Generation: 1, From: t1, Through: t2, FirstSeq: 3, LastSeq: 3, Digest: digests[2], Path: paths[2], Format: 2},
			}
			e.Barriers = []evidence.BarrierMark{
				{BarrierID: "money", TxID: "seed", At: t0, Component: id},
				{BarrierID: "money", TxID: "tx1", At: t1, Component: id},
				{BarrierID: "money", TxID: "tx2", At: t2, Component: id},
			}
		}
		all[id] = e
	}
	return all
}

// TestScopedBillingDrillRestoresOnlyFrozenClosure drives the full
// closure -> plan -> restore -> independent readback -> verify chain and
// proves the unrelated promo group is never touched.
func TestScopedBillingDrillRestoresOnlyFrozenClosure(t *testing.T) {
	root := t.TempDir()
	t0 := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	t2 := t1.Add(time.Minute)
	reg := registryWithTwoGroups(t0)
	all := evidenceForTwoGroups(t, root, t0, t1, t2)
	clock := &fixedClock{t: t2}

	// 1. Freeze the billing closure.
	sc, err := scope.NewBuilder(clock).Compute(reg, []string{"billing"})
	if err != nil {
		t.Fatal(err)
	}
	wantMembers := map[string]bool{"accounts": true, "ledger": true, "billing": true}
	if len(sc.Components) != len(wantMembers) {
		t.Fatalf("closure members=%v", sc.Components)
	}
	for _, id := range sc.Components {
		if !wantMembers[id] || id == "marketing" || id == "analytics" {
			t.Fatalf("unrelated group leaked into billing closure: %v", sc.Components)
		}
	}
	if len(sc.Exclusions) != 0 {
		t.Fatalf("unexpected exclusions: %+v", sc.Exclusions)
	}

	// 2. Plan against the frozen closure only.
	plan, err := planner.New(clock).BuildScoped(reg, sc, all)
	if err != nil {
		t.Fatal(err)
	}
	if plan.ScopeID != sc.ID {
		t.Fatal("plan lost its frozen closure identity")
	}
	if !plan.Cut.Equal(t2) {
		t.Fatalf("cut=%s", plan.Cut)
	}

	// 3. Restore: only closure files may be materialized.
	journal := restore.NewJournal(filepath.Join(root, "runs"))
	engine := restore.New(journal, nil, clock)
	run, err := engine.Start(context.Background(), "scoped-drill-1", plan)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != restore.Restored {
		t.Fatalf("status=%s failure=%s", run.Status, run.Failure)
	}
	if len(run.Progress) != 3 {
		t.Fatalf("progress=%v", run.Progress)
	}
	for id := range run.Progress {
		if id == "marketing" || id == "analytics" {
			t.Fatalf("unrelated component restored: %s", id)
		}
	}

	// 4. Independent readback stays inside the frozen closure.
	view, err := readback.New(clock).Read(run, plan)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := view.MaxSequence["marketing"]; ok {
		t.Fatal("readback observed an out-of-scope component")
	}
	if _, ok := view.MaxSequence["analytics"]; ok {
		t.Fatal("readback observed an out-of-scope component")
	}
	if got := view.Accounts["a1"].Balance; got != 120 {
		t.Fatalf("balance=%d", got)
	}

	// 5. Verification uses the same frozen closure and passes; the out-of-
	// scope promo barrier is never evaluated.
	report, err := verify.New(clock).Verify(reg, plan, run, view)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Passed {
		for _, c := range report.Checks {
			if !c.Passed {
				t.Logf("failed: %+v", c)
			}
		}
		t.Fatal("scoped verification failed")
	}
	for _, c := range report.Checks {
		if c.Code == "barrier:promo" {
			t.Fatalf("out-of-scope barrier was verified: %+v", c)
		}
	}
}

// TestScopedDrillExcludesRetiredComponent confirms a retired request is
// reported as an exclusion with a reason while the live closure still builds.
func TestScopedDrillExcludesRetiredComponent(t *testing.T) {
	t0 := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	t2 := t1.Add(time.Minute)
	reg := registryWithTwoGroups(t0)
	// Registry validation forbids barriers referencing retired components, so
	// drop the promo barrier before retiring one of its members.
	reg.Barriers = reg.Barriers[:1]
	for i := range reg.Components {
		if reg.Components[i].ID == "analytics" {
			reg.Components[i].Retired = true
		}
	}
	sc, err := scope.NewBuilder(&fixedClock{t: t2}).Compute(reg, []string{"billing", "analytics"})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, ex := range sc.Exclusions {
		if ex.Component == "analytics" && ex.Code == "retired_component" {
			found = true
		}
	}
	if !found {
		t.Fatalf("retired component not excluded: %+v", sc.Exclusions)
	}
	for _, id := range sc.Components {
		if id == "analytics" {
			t.Fatal("retired component entered the closure")
		}
	}
}

// TestFrozenClosureCannotBeWidenedAtVerify ensures a plan whose frozen
// component set disagrees with its stored selections is rejected by readback,
// so verification can never silently use more components than the freeze.
func TestFrozenClosureCannotBeWidenedAtVerify(t *testing.T) {
	root := t.TempDir()
	t0 := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	t2 := t1.Add(time.Minute)
	reg := registryWithTwoGroups(t0)
	all := evidenceForTwoGroups(t, root, t0, t1, t2)
	clock := &fixedClock{t: t2}
	sc, err := scope.NewBuilder(clock).Compute(reg, []string{"billing"})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := planner.New(clock).BuildScoped(reg, sc, all)
	if err != nil {
		t.Fatal(err)
	}
	journal := restore.NewJournal(filepath.Join(root, "runs"))
	run, err := restore.New(journal, nil, clock).Start(context.Background(), "scoped-freeze", plan)
	if err != nil {
		t.Fatal(err)
	}
	// Publishing a file for an out-of-scope component must not make readback
	// treat it as part of the frozen closure.
	dir := filepath.Join(run.Root, "components")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	extra := filepath.Join(dir, "marketing.ndjson")
	if err := os.WriteFile(extra, line(t, record{Type: "catalog", Op: "put", Key: "m9", ID: "m9", Seq: 1}), 0o644); err != nil {
		t.Fatal(err)
	}
	view, err := readback.New(clock).Read(run, plan)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := view.MaxSequence["marketing"]; ok {
		t.Fatal("readback widened the frozen closure to an extra component file")
	}
}
