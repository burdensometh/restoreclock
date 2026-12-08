package planner

import (
	"testing"
	"time"

	"restoreclock/evidence"
)

func TestPlanRecordsBatchIdentity(t *testing.T) {
	r, all, _, t2 := planFixture()
	p1, err := New(fixedClock{t2}).BuildWithBatch(r, all, "batch-1")
	if err != nil {
		t.Fatal(err)
	}
	p2, err := New(fixedClock{t2}).BuildWithBatch(r, all, "batch-2")
	if err != nil {
		t.Fatal(err)
	}
	if p1.EvidenceBatchID != "batch-1" {
		t.Fatalf("batch id=%q", p1.EvidenceBatchID)
	}
	if p1.EvidenceSetID == "" || p1.EvidenceSetID != p2.EvidenceSetID {
		t.Fatalf("evidence set identity should be stable: %q %q", p1.EvidenceSetID, p2.EvidenceSetID)
	}
	if p1.ID == p2.ID {
		t.Fatal("plans from different batches share an identity")
	}
	// The same batch and the same evidence revision must canonicalize to the
	// same plan identity regardless of rebuild time.
	p3, err := New(fixedClock{t2.Add(time.Hour)}).BuildWithBatch(r, all, "batch-1")
	if err != nil {
		t.Fatal(err)
	}
	if p3.ID != p1.ID {
		t.Fatalf("same batch produced unstable plan: %s vs %s", p1.ID, p3.ID)
	}
}

func TestPlanIdentityChangesWithEvidenceRevision(t *testing.T) {
	r, all, _, t2 := planFixture()
	p1, err := New(fixedClock{t2}).BuildWithBatch(r, all, "batch-1")
	if err != nil {
		t.Fatal(err)
	}
	e := all["b"]
	e.Revision = 2
	all["b"] = e
	p2, err := New(fixedClock{t2}).BuildWithBatch(r, all, "batch-2")
	if err != nil {
		t.Fatal(err)
	}
	if p1.EvidenceSetID == p2.EvidenceSetID {
		t.Fatal("evidence set identity ignored a revision change")
	}
	if p1.ID == p2.ID {
		t.Fatal("evidence replacement did not change plan identity")
	}
}

func TestExplainImpactRecordsBatches(t *testing.T) {
	r, all, _, t2 := planFixture()
	before, err := New(fixedClock{t2}).BuildWithBatch(r, all, "batch-1")
	if err != nil {
		t.Fatal(err)
	}
	next := map[string]evidence.ComponentEvidence{}
	for id, e := range all {
		next[id] = e
	}
	impact, err := New(fixedClock{t2}).ExplainImpact(r, before, next, "batch-2")
	if err != nil {
		t.Fatal(err)
	}
	if impact.OldBatchID != "batch-1" || impact.NewBatchID != "batch-2" {
		t.Fatalf("impact batches=%q -> %q", impact.OldBatchID, impact.NewBatchID)
	}
}
