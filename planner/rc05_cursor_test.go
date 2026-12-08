package planner

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"restoreclock/evidence"
	"restoreclock/source"
)

// rc05FixedClock is a deterministic clock for the RC05 cursor tests.
type rc05FixedClock struct{ t time.Time }

func (f rc05FixedClock) Now() time.Time { return f.t }

// rc05PlanFixture is the small three-component fixture also used by the
// baseline planner tests (t0 snapshot, boundaries at t1 and t2, one barrier).
func rc05PlanFixture() (source.Registry, map[string]evidence.ComponentEvidence, time.Time, time.Time) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	t2 := t1.Add(time.Minute)
	r := source.Registry{Generation: 1, CreatedAt: t0, Components: []source.Component{
		{ID: "a", Kind: "accounts", Format: 2, Required: true},
		{ID: "b", Kind: "ledger", Format: 2, Required: true, Dependencies: []string{"a"}},
		{ID: "c", Kind: "catalog", Format: 2, Required: true, Dependencies: []string{"b"}},
	}, Barriers: []source.Barrier{{ID: "tx", Components: []string{"a", "b", "c"}}}}
	all := map[string]evidence.ComponentEvidence{}
	for _, id := range []string{"a", "b", "c"} {
		all[id] = evidence.ComponentEvidence{
			ComponentID: id, RegistryGeneration: 1, Revision: 1, CollectedAt: t2,
			Snapshot: evidence.Snapshot{ID: "s-" + id, ComponentID: id, Generation: 1, At: t0, LastSeq: 1, Digest: "d", Path: "p", Format: 2},
			Segments: []evidence.Segment{
				{ID: "l1-" + id, ComponentID: id, Generation: 1, From: t0, Through: t1, FirstSeq: 2, LastSeq: 2, Digest: "d", Path: "p", Format: 2},
				{ID: "l2-" + id, ComponentID: id, Generation: 1, From: t1, Through: t2, FirstSeq: 3, LastSeq: 3, Digest: "d", Path: "p", Format: 2},
			},
			Barriers: []evidence.BarrierMark{
				{BarrierID: "tx", TxID: "one", At: t1, Component: id},
				{BarrierID: "tx", TxID: "two", At: t2, Component: id},
			},
		}
	}
	return r, all, t1, t2
}

// rc05ScaleFixture builds three components with n aligned, strictly chained
// log segments each: exactly the 3 x 200,000 shape called out by the task
// (the shipped benchmark covers 3 x 20,000).
func rc05ScaleFixture(n int) (source.Registry, map[string]evidence.ComponentEvidence) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	r := source.Registry{Generation: 1, CreatedAt: t0, Components: []source.Component{
		{ID: "a", Kind: "accounts", Format: 2, Required: true},
		{ID: "b", Kind: "ledger", Format: 2, Required: true, Dependencies: []string{"a"}},
		{ID: "c", Kind: "catalog", Format: 2, Required: true, Dependencies: []string{"b"}},
	}}
	all := map[string]evidence.ComponentEvidence{}
	for _, id := range []string{"a", "b", "c"} {
		e := evidence.ComponentEvidence{
			ComponentID: id, RegistryGeneration: 1, Revision: 1, CollectedAt: t0,
			Snapshot: evidence.Snapshot{ID: "s-" + id, ComponentID: id, Generation: 1, At: t0, LastSeq: 1, Digest: "d", Path: "p", Format: 2},
		}
		for i := 0; i < n; i++ {
			at := t0.Add(time.Duration(i+1) * time.Second)
			e.Segments = append(e.Segments, evidence.Segment{
				ID: fmt.Sprintf("%s-%d", id, i), ComponentID: id, Generation: 1,
				From: at.Add(-time.Second), Through: at, FirstSeq: uint64(i + 2), LastSeq: uint64(i + 2),
				Digest: "d", Path: "p", Format: 2,
			})
		}
		all[id] = e
	}
	return r, all
}

// TestRC05Scale200kCursorMatchesReference is the task's headline acceptance:
// with 200,000 segments per component the cursor-driven Build must choose the
// same cut as the deliberately simple ReferenceCut oracle.
func TestRC05Scale200kCursorMatchesReference(t *testing.T) {
	r, all := rc05ScaleFixture(200000)
	clk := rc05FixedClock{t: time.Date(2026, 1, 3, 7, 33, 20, 0, time.UTC)}
	p, err := New(clk).Build(r, all)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	ref, ok := ReferenceCut(r, all)
	if !ok {
		t.Fatal("ReferenceCut found no cut")
	}
	if !p.Cut.Equal(ref) {
		t.Fatalf("cursor cut %s != ReferenceCut %s", p.Cut, ref)
	}
	if p.ID == "" {
		t.Fatal("plan identity missing")
	}

	// The cursor sweep itself must stay allocation-bounded in segment count:
	// only the O(components) cursor objects are allocated; walking 600k
	// boundaries must not allocate per candidate.
	order, err := r.RestoreOrder()
	if err != nil {
		t.Fatal(err)
	}
	avg := testing.AllocsPerRun(3, func() {
		c := newCutCursor(order, all)
		for {
			if _, ok := c.Next(); !ok {
				break
			}
		}
	})
	if avg > 32 {
		t.Fatalf("cursor sweep averaged %.1f allocations/run, want bounded O(components) (<=32)", avg)
	}
	t.Logf("200k x3 cut=%s plan=%s cursor sweep avg allocs=%.1f", p.Cut, p.ID[:12], avg)
}

func BenchmarkRC05CursorSweep200k(b *testing.B) {
	r, all := rc05ScaleFixture(200000)
	order, err := r.RestoreOrder()
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c := newCutCursor(order, all)
		for {
			if _, ok := c.Next(); !ok {
				break
			}
		}
	}
}

func BenchmarkRC05Build200k(b *testing.B) {
	r, all := rc05ScaleFixture(200000)
	clk := rc05FixedClock{t: time.Date(2026, 1, 3, 7, 33, 20, 0, time.UTC)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := New(clk).Build(r, all); err != nil {
			b.Fatal(err)
		}
	}
}

// TestRC05CutCursorRevisionInvalidation proves a cursor bound to one evidence
// revision set is rejected after the revisions change and that planning with
// the replacement evidence never reuses old cursor positions.
func TestRC05CutCursorRevisionInvalidation(t *testing.T) {
	r, all, _, t2 := rc05PlanFixture()
	t3 := t2.Add(time.Minute)
	clk := rc05FixedClock{t: t2}

	first, err := New(clk).Build(r, all)
	if err != nil {
		t.Fatal(err)
	}
	if !first.Cut.Equal(t2) {
		t.Fatalf("initial cut=%s want %s", first.Cut, t2)
	}

	order, err := r.RestoreOrder()
	if err != nil {
		t.Fatal(err)
	}
	cur, err := NewCutCursor(order, all)
	if err != nil {
		t.Fatal(err)
	}
	if err := cur.CheckBinding(all); err != nil {
		t.Fatalf("cursor should match its binding: %v", err)
	}
	cand, ok := cur.Next()
	if !ok || !cand.Shared || !cand.Time.Equal(t2) {
		t.Fatalf("first cursor candidate=%+v ok=%v, want shared %s", cand, ok, t2)
	}

	// Publish revision 2 for every component: one new aligned boundary at t3.
	for _, id := range order {
		e := all[id]
		e.Revision = 2
		e.Segments = append(append([]evidence.Segment(nil), e.Segments...), evidence.Segment{
			ID: "new-tail-" + id, ComponentID: id, Generation: 1,
			From: t2, Through: t3, FirstSeq: 4, LastSeq: 4, Digest: "d", Path: "p", Format: 2,
		})
		all[id] = e
	}

	if err := cur.CheckBinding(all); !errors.Is(err, ErrCursorStale) {
		t.Fatalf("old cursor after revision change: want ErrCursorStale, got %v", err)
	}

	fresh, err := NewCutCursor(order, all)
	if err != nil {
		t.Fatal(err)
	}
	if err := fresh.CheckBinding(all); err != nil {
		t.Fatalf("fresh cursor should bind revision 2: %v", err)
	}
	top, ok := fresh.Next()
	if !ok || !top.Shared || !top.Time.Equal(t3) {
		t.Fatalf("fresh cursor top=%+v ok=%v want shared %s", top, ok, t3)
	}

	clk2 := rc05FixedClock{t: t3}
	second, err := New(clk2).Build(r, all)
	if err != nil {
		t.Fatal(err)
	}
	if !second.Cut.Equal(t3) {
		t.Fatalf("revised cut=%s want %s", second.Cut, t3)
	}
	if second.ID == first.ID {
		t.Fatal("plan identity did not change after evidence revision")
	}

	// Rebuilding revision 2 repeatedly stays identity-deterministic.
	again, err := New(clk2).Build(r, all)
	if err != nil {
		t.Fatal(err)
	}
	if again.ID != second.ID {
		t.Fatalf("revision 2 identity not deterministic: %s != %s", again.ID, second.ID)
	}
}

// TestRC05BarrierReasonOrderDeterministic covers a cut at which two barrier
// transactions are incomplete: the reported reason must pick a fixed
// transaction order so the plan identity stays stable across runs.
func TestRC05BarrierReasonOrderDeterministic(t *testing.T) {
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	t2 := t1.Add(time.Minute)
	r := source.Registry{Generation: 1, CreatedAt: t0, Components: []source.Component{
		{ID: "a", Kind: "accounts", Format: 2, Required: true},
		{ID: "b", Kind: "ledger", Format: 2, Required: true, Dependencies: []string{"a"}},
		{ID: "c", Kind: "catalog", Format: 2, Required: true, Dependencies: []string{"b"}},
	}, Barriers: []source.Barrier{{ID: "b1", Components: []string{"a", "b", "c"}}}}
	all := map[string]evidence.ComponentEvidence{}
	for _, id := range []string{"a", "b", "c"} {
		e := evidence.ComponentEvidence{
			ComponentID: id, RegistryGeneration: 1, Revision: 1, CollectedAt: t2,
			Snapshot: evidence.Snapshot{ID: "s-" + id, ComponentID: id, Generation: 1, At: t0, LastSeq: 1, Digest: "d", Path: "p", Format: 2},
			Segments: []evidence.Segment{
				{ID: "l1-" + id, ComponentID: id, Generation: 1, From: t0, Through: t1, FirstSeq: 2, LastSeq: 2, Digest: "d", Path: "p", Format: 2},
				{ID: "l2-" + id, ComponentID: id, Generation: 1, From: t1, Through: t2, FirstSeq: 3, LastSeq: 3, Digest: "d", Path: "p", Format: 2},
			},
		}
		// At t2: transaction alpha is known only on a (1/3), zeta on a,b (2/3).
		// Marks live on the owning component's evidence, as in CollectLocal output.
		switch id {
		case "a":
			e.Barriers = []evidence.BarrierMark{
				{BarrierID: "b1", TxID: "alpha", At: t2, Component: "a"},
				{BarrierID: "b1", TxID: "zeta", At: t2, Component: "a"},
			}
		case "b":
			e.Barriers = []evidence.BarrierMark{
				{BarrierID: "b1", TxID: "zeta", At: t2, Component: "b"},
			}
		}
		all[id] = e
	}
	clk := rc05FixedClock{t: t2}
	p1, err := New(clk).Build(r, all)
	if err != nil {
		t.Fatal(err)
	}
	if !p1.Cut.Equal(t1) {
		t.Fatalf("cut=%s want fallback %s", p1.Cut, t1)
	}
	var found *Reason
	for i := range p1.Reasons {
		if p1.Reasons[i].Code == "incomplete_barrier" && p1.Reasons[i].Candidate.Equal(t2) {
			found = &p1.Reasons[i]
		}
	}
	if found == nil {
		t.Fatalf("missing incomplete_barrier reason at t2: %+v", p1.Reasons)
	}
	if want := "transaction alpha has 1/3 members"; !strings.Contains(found.Detail, want) {
		t.Fatalf("detail=%q want substring %q (fixed tx order)", found.Detail, want)
	}
	p2, err := New(clk).Build(r, all)
	if err != nil {
		t.Fatal(err)
	}
	if p2.ID != p1.ID {
		t.Fatalf("plan identity unstable with multiple incomplete transactions: %s != %s", p1.ID, p2.ID)
	}
}

// TestRC05CursorHandlesShuffledSegments ensures evidence whose segments are
// stored out of first-sequence order still yields the ReferenceCut answer via
// the cursor's ordered-index fallback.
func TestRC05CursorHandlesShuffledSegments(t *testing.T) {
	r, all, _, t2 := rc05PlanFixture()
	for id, e := range all {
		if len(e.Segments) != 2 {
			t.Fatalf("fixture changed: %d segments", len(e.Segments))
		}
		e.Segments[0], e.Segments[1] = e.Segments[1], e.Segments[0]
		all[id] = e
	}
	p, err := New(rc05FixedClock{t: t2}).Build(r, all)
	if err != nil {
		t.Fatal(err)
	}
	ref, ok := ReferenceCut(r, all)
	if !ok || !p.Cut.Equal(ref) || !p.Cut.Equal(t2) {
		t.Fatalf("build=%s ref=%s ok=%v want %s", p.Cut, ref, ok, t2)
	}
}
