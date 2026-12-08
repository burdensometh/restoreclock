package planner

import (
	"errors"
	"testing"
	"time"

	"restoreclock/evidence"
	"restoreclock/scope"
	"restoreclock/source"
)

// scopedFixture builds two independent barrier groups:
//
//	accounts -> ledger -> billing   (barrier money: accounts+ledger)
//	marketing, analytics            (barrier promo: marketing+analytics)
//
// No dependency or barrier links the groups, so a billing request freezes
// exactly {accounts, ledger, billing} and never drags marketing in.
//
// Marketing and analytics lack the t2 evidence boundary that the billing
// chain shares, so a whole-registry plan cannot reach t2 while the scoped
// plan can.
func scopedFixture(t *testing.T) (source.Registry, map[string]evidence.ComponentEvidence) {
	t.Helper()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	t2 := t1.Add(time.Minute)
	reg := source.Registry{
		Generation: 3, CreatedAt: t0,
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
	mk := func(id string, boundaries []time.Time, barrierIDs []string) evidence.ComponentEvidence {
		segs := []evidence.Segment{}
		for i := 1; i < len(boundaries); i++ {
			segs = append(segs, evidence.Segment{ID: id + "-seg" + string(rune('0'+i)), ComponentID: id, Generation: 3, From: boundaries[i-1], Through: boundaries[i], FirstSeq: uint64(i + 1), LastSeq: uint64(i + 1), Digest: "d", Path: "p", Format: 2})
		}
		marks := []evidence.BarrierMark{}
		for _, bid := range barrierIDs {
			marks = append(marks, evidence.BarrierMark{BarrierID: bid, TxID: "tx-" + bid, At: t1, Component: id})
		}
		return evidence.ComponentEvidence{ComponentID: id, RegistryGeneration: 3, Revision: 1, CollectedAt: t2,
			Snapshot: evidence.Snapshot{ID: id + "-snap", ComponentID: id, Generation: 3, At: boundaries[0], LastSeq: 1, Digest: "d", Path: "p", Format: 2},
			Segments: segs, Barriers: marks}
	}
	all := map[string]evidence.ComponentEvidence{}
	for _, id := range []string{"accounts", "ledger", "billing"} {
		all[id] = mk(id, []time.Time{t0, t1, t2}, []string{"money"})
	}
	// The promo group stops at t1+30s and lacks t2: no shared t2 cut
	// registry-wide, but the billing closure is unaffected.
	for _, id := range []string{"marketing", "analytics"} {
		all[id] = mk(id, []time.Time{t0, t1.Add(30 * time.Second)}, []string{"promo"})
	}
	return reg, all
}

func TestBuildScopedConfinesCutAndSelections(t *testing.T) {
	reg, all := scopedFixture(t)
	t2 := time.Date(2026, 2, 1, 0, 2, 0, 0, time.UTC)
	sc, err := scope.NewBuilder(fixedClock{t2}).Compute(reg, []string{"billing"})
	if err != nil {
		t.Fatal(err)
	}
	wantMembers := map[string]bool{"accounts": true, "ledger": true, "billing": true}
	if len(sc.Components) != len(wantMembers) {
		t.Fatalf("closure=%v", sc.Components)
	}
	for _, id := range sc.Components {
		if !wantMembers[id] {
			t.Fatalf("unexpected closure member %s", id)
		}
	}
	p, err := New(fixedClock{t2}).BuildScoped(reg, sc, all)
	if err != nil {
		t.Fatal(err)
	}
	if !p.Cut.Equal(t2) {
		t.Fatalf("scoped cut=%s want=%s", p.Cut, t2)
	}
	if p.ScopeID != sc.ID || len(p.ScopeComponents) != 3 {
		t.Fatalf("plan did not freeze closure: scope=%s members=%v", p.ScopeID, p.ScopeComponents)
	}
	if len(p.Selections) != 3 {
		t.Fatalf("selections=%v", p.Selections)
	}
	if _, ok := p.Selections["marketing"]; ok {
		t.Fatal("out-of-scope marketing leaked into scoped plan")
	}
	// A whole-registry build cannot reach t2 because the promo group lacks
	// that boundary, so the scoped cut is genuinely better for this drill.
	full, err := New(fixedClock{t2}).Build(reg, all)
	if err != nil {
		t.Fatal(err)
	}
	if !full.Cut.Before(t2) {
		t.Fatalf("full cut=%s expected to lag scoped cut", full.Cut)
	}
}

func TestBuildScopedRefusesCrossingBarrier(t *testing.T) {
	reg, all := scopedFixture(t)
	t2 := time.Date(2026, 2, 1, 0, 2, 0, 0, time.UTC)
	sc, err := scope.NewBuilder(fixedClock{t2}).Compute(reg, []string{"billing"})
	if err != nil {
		t.Fatal(err)
	}
	// Hand-build a freeze that splits the promo barrier by pulling marketing
	// in without analytics. This cannot come from scope.Compute (which always
	// completes barrier membership); it proves the planner rejects a tampered
	// freeze rather than silently evaluating half an atomic transaction.
	bad := sc
	bad.Components = append(append([]string(nil), sc.Components...), "marketing")
	bad.Inclusions = append(append([]scope.Inclusion(nil), sc.Inclusions...),
		scope.Inclusion{Component: "marketing", Basis: scope.BasisBarrier, Because: "promo"})
	bad.ID, _ = bad.CanonicalID()
	if _, err := New(fixedClock{t2}).BuildScoped(reg, bad, all); err == nil {
		t.Fatal("plan accepted a barrier crossing the closure boundary")
	}
}

func TestBuildScopedRejectsForeignGenerationEvidence(t *testing.T) {
	reg, all := scopedFixture(t)
	t2 := time.Date(2026, 2, 1, 0, 2, 0, 0, time.UTC)
	sc, err := scope.NewBuilder(fixedClock{t2}).Compute(reg, []string{"billing"})
	if err != nil {
		t.Fatal(err)
	}
	e := all["ledger"]
	e.RegistryGeneration = 99
	all["ledger"] = e
	_, err = New(fixedClock{t2}).BuildScoped(reg, sc, all)
	var no *NoCommonCut
	if !errors.As(err, &no) {
		t.Fatalf("got %T %v", err, err)
	}
}

func TestBuildScopedPlanIdentityChangesWithScope(t *testing.T) {
	reg, all := scopedFixture(t)
	t2 := time.Date(2026, 2, 1, 0, 2, 0, 0, time.UTC)
	sc1, err := scope.NewBuilder(fixedClock{t2}).Compute(reg, []string{"billing"})
	if err != nil {
		t.Fatal(err)
	}
	sc2, err := scope.NewBuilder(fixedClock{t2}).Compute(reg, []string{"ledger"})
	if err != nil {
		t.Fatal(err)
	}
	p1, err := New(fixedClock{t2}).BuildScoped(reg, sc1, all)
	if err != nil {
		t.Fatal(err)
	}
	p2, err := New(fixedClock{t2}).BuildScoped(reg, sc2, all)
	if err != nil {
		t.Fatal(err)
	}
	if p1.ID == p2.ID {
		t.Fatal("different closures produced identical plan identities")
	}
}
