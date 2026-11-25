package planner

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"restoreclock/evidence"
	"restoreclock/source"
)

type fixedClock struct{ t time.Time }

func (f fixedClock) Now() time.Time { return f.t }

func planFixture() (source.Registry, map[string]evidence.ComponentEvidence, time.Time, time.Time) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	t2 := t1.Add(time.Minute)
	r := source.Registry{Generation: 1, CreatedAt: t0, Components: []source.Component{{ID: "a", Kind: "accounts", Format: 2, Required: true}, {ID: "b", Kind: "ledger", Format: 2, Required: true, Dependencies: []string{"a"}}, {ID: "c", Kind: "catalog", Format: 2, Required: true, Dependencies: []string{"b"}}}, Barriers: []source.Barrier{{ID: "tx", Components: []string{"a", "b", "c"}}}}
	all := map[string]evidence.ComponentEvidence{}
	for _, id := range []string{"a", "b", "c"} {
		all[id] = evidence.ComponentEvidence{ComponentID: id, RegistryGeneration: 1, Revision: 1, CollectedAt: t2, Snapshot: evidence.Snapshot{ID: "s-" + id, ComponentID: id, Generation: 1, At: t0, LastSeq: 1, Digest: "d", Path: "p", Format: 2}, Segments: []evidence.Segment{{ID: "l1-" + id, ComponentID: id, Generation: 1, From: t0, Through: t1, FirstSeq: 2, LastSeq: 2, Digest: "d", Path: "p", Format: 2}, {ID: "l2-" + id, ComponentID: id, Generation: 1, From: t1, Through: t2, FirstSeq: 3, LastSeq: 3, Digest: "d", Path: "p", Format: 2}}, Barriers: []evidence.BarrierMark{{BarrierID: "tx", TxID: "one", At: t1, Component: id}, {BarrierID: "tx", TxID: "two", At: t2, Component: id}}}
	}
	return r, all, t1, t2
}

func TestLatestCommonCutMatchesReference(t *testing.T) {
	r, all, _, t2 := planFixture()
	p, err := New(fixedClock{t2}).Build(r, all)
	if err != nil {
		t.Fatal(err)
	}
	if !p.Cut.Equal(t2) {
		t.Fatalf("cut=%s", p.Cut)
	}
	ref, ok := ReferenceCut(r, all)
	if !ok || !ref.Equal(p.Cut) {
		t.Fatalf("reference=%s ok=%v", ref, ok)
	}
	if p.ID == "" {
		t.Fatal("plan id empty")
	}
}

func TestIncompleteBarrierFallsBack(t *testing.T) {
	r, all, t1, t2 := planFixture()
	e := all["c"]
	e.Barriers = e.Barriers[:1]
	all["c"] = e
	p, err := New(fixedClock{t2}).Build(r, all)
	if err != nil {
		t.Fatal(err)
	}
	if !p.Cut.Equal(t1) {
		t.Fatalf("cut=%s want=%s", p.Cut, t1)
	}
	found := false
	for _, r := range p.Reasons {
		if r.Code == "incomplete_barrier" {
			found = true
		}
	}
	if !found {
		t.Fatal("missing barrier reason")
	}
}

func TestNoCommonCutCarriesReasons(t *testing.T) {
	r, all, _, t2 := planFixture()
	delete(all, "b")
	_, err := New(fixedClock{t2}).Build(r, all)
	var no *NoCommonCut
	if !errors.As(err, &no) {
		t.Fatalf("got %T %v", err, err)
	}
	if len(no.Reasons) == 0 {
		t.Fatal("missing reasons")
	}
}

func BenchmarkCommonCutTwentyThousandSegments(b *testing.B) {
	r, all, _, _ := planFixture()
	t0 := all["a"].Snapshot.At
	for id, e := range all {
		e.Segments = nil
		for i := 0; i < 20000; i++ {
			at := t0.Add(time.Duration(i+1) * time.Second)
			e.Segments = append(e.Segments, evidence.Segment{ID: fmt.Sprintf("%s-%d", id, i), ComponentID: id, Generation: 1, From: at.Add(-time.Second), Through: at, FirstSeq: uint64(i + 2), LastSeq: uint64(i + 2), Digest: "d", Path: "p", Format: 2})
		}
		e.Barriers = nil
		all[id] = e
	}
	r.Barriers = nil
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := New(fixedClock{t0}).Build(r, all); err != nil {
			b.Fatal(err)
		}
	}
}
