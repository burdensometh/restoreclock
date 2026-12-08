package planner

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"restoreclock/evidence"
	"restoreclock/source"
)

// New plans must not treat v1-declared coverage as selectable: it was never
// re-scanned from the original entries, so the builder rejects it with an
// explicit reason instead of planning a cut on invented boundaries.
func TestLegacyEvidenceIsNotPlannable(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	reg := source.Registry{Generation: 1, CreatedAt: t0, Components: []source.Component{
		{ID: "a", Kind: "accounts", Format: 2, Required: true},
		{ID: "b", Kind: "ledger", Format: 2, Required: true, Dependencies: []string{"a"}},
	}}
	all := map[string]evidence.ComponentEvidence{}
	for _, id := range []string{"a", "b"} {
		raw, err := json.Marshal(evidence.LegacyV1{Format: 1, Component: id, Generation: 1, Revision: 1,
			SnapshotID: "s-" + id, SnapshotAt: t0.UTC().Format(time.RFC3339Nano), Path: "p", SHA256: "d",
			Through: t0.Add(2 * time.Minute).UTC().Format(time.RFC3339Nano), Sequence: 3})
		if err != nil {
			t.Fatal(err)
		}
		e, err := evidence.DecodeLegacyV1(raw)
		if err != nil {
			t.Fatal(err)
		}
		all[id] = e
	}
	_, err := New(fixedClock{t0}).Build(reg, all)
	var noCut *NoCommonCut
	if !errors.As(err, &noCut) {
		t.Fatalf("got %v", err)
	}
	found := map[string]bool{}
	for _, r := range noCut.Reasons {
		if r.Code == "legacy_evidence" {
			found[r.Component] = true
		}
	}
	if len(found) != 2 {
		t.Fatalf("reasons=%+v", noCut.Reasons)
	}
}
