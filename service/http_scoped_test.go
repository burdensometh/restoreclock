package service

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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

type httpClock struct{ t time.Time }

func (c httpClock) Now() time.Time { return c.t }

func newTestHTTP(t *testing.T) (*HTTP, source.Registry, map[string]evidence.ComponentEvidence, string) {
	t.Helper()
	root := t.TempDir()
	t0 := time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	t2 := t1.Add(time.Minute)
	reg := source.Registry{
		Generation: 1, CreatedAt: t0,
		Components: []source.Component{
			{ID: "accounts", Kind: "accounts", Format: 2, Required: true},
			{ID: "ledger", Kind: "ledger", Format: 2, Required: true, Dependencies: []string{"accounts"}},
			{ID: "billing", Kind: "billing", Format: 2, Required: true, Dependencies: []string{"ledger"}},
			{ID: "marketing", Kind: "marketing", Format: 2, Required: false},
			{ID: "legacy_archive", Kind: "archive", Format: 2, Required: false, Retired: true},
		},
		Barriers: []source.Barrier{
			{ID: "money", Components: []string{"accounts", "ledger"}},
		},
	}
	payload := func(name string, b []byte) (string, string) {
		p := filepath.Join(root, "payloads", name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, b, 0o644); err != nil {
			t.Fatal(err)
		}
		return p, evidence.DigestBytes(b)
	}
	all := map[string]evidence.ComponentEvidence{}
	for _, id := range []string{"accounts", "ledger", "billing", "marketing"} {
		snapB := []byte(`{"seq":1,"op":"put","key":"` + id + `-k"}` + "\n")
		segB := []byte(`{"seq":2,"op":"put","key":"` + id + `-k"}` + "\n")
		sp, sd := payload(id+"-snap.ndjson", snapB)
		lp, ld := payload(id+"-seg.ndjson", segB)
		all[id] = evidence.ComponentEvidence{ComponentID: id, RegistryGeneration: 1, Revision: 1, CollectedAt: t2,
			Snapshot: evidence.Snapshot{ID: id + "-s0", ComponentID: id, Generation: 1, At: t0, LastSeq: 1, Digest: sd, Path: sp, Format: 2},
			Segments: []evidence.Segment{{ID: id + "-l1", ComponentID: id, Generation: 1, From: t0, Through: t1, FirstSeq: 2, LastSeq: 2, Digest: ld, Path: lp, Format: 2}},
			Barriers: []evidence.BarrierMark{{BarrierID: "money", TxID: "tx1", At: t1, Component: id}}}
	}
	o := &Orchestrator{
		Registry: source.NewStore(filepath.Join(root, "registry.json")),
		Evidence: evidence.NewStore(filepath.Join(root, "evidence")),
		Plans:    planner.Store{Root: filepath.Join(root, "plans")},
		Planner:  planner.New(httpClock{t2}),
		Scopes:   scope.Store{Root: filepath.Join(root, "closures")},
		Scoper:   scope.NewBuilder(httpClock{t2}),
		Runs:     restore.New(restore.NewJournal(filepath.Join(root, "runs")), nil, httpClock{t2}),
		Reader:   readback.New(httpClock{t2}),
		Verifier: verify.New(httpClock{t2}),
		Reports:  verify.Store{Root: filepath.Join(root, "reports")},
		Receipts: &Receipts{Root: filepath.Join(root, "receipts")},
	}
	if err := o.Registry.Put(0, reg); err != nil {
		t.Fatal(err)
	}
	for _, e := range all {
		if err := o.Evidence.Put(0, e); err != nil {
			t.Fatal(err)
		}
	}
	return &HTTP{O: o, MaxBody: 4 << 20}, reg, all, root
}

func do(t *testing.T, h *HTTP, method, path string, body any, idem string) *httptest.ResponseRecorder {
	t.Helper()
	var r *http.Request
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		r = httptest.NewRequest(method, path, bytes.NewReader(b))
	} else {
		r = httptest.NewRequest(method, path, nil)
	}
	if idem != "" {
		r.Header.Set("Idempotency-Key", idem)
	}
	w := httptest.NewRecorder()
	h.Handler().ServeHTTP(w, r)
	return w
}

func TestHTTPClosureThenScopedPlanAndRun(t *testing.T) {
	h, _, _, _ := newTestHTTP(t)
	// Request a billing-only drill.
	w := do(t, h, http.MethodPost, "/v1/closures", map[string]any{"components": []string{"billing"}}, "")
	if w.Code != 200 {
		t.Fatalf("closure status=%d body=%s", w.Code, w.Body.String())
	}
	var sc scope.Closure
	if err := json.Unmarshal(w.Body.Bytes(), &sc); err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"accounts": true, "ledger": true, "billing": true}
	if len(sc.Components) != len(want) {
		t.Fatalf("closure=%v", sc.Components)
	}
	for _, id := range sc.Components {
		if !want[id] {
			t.Fatalf("unexpected member %s", id)
		}
	}
	// The freeze is retrievable by identity.
	w = do(t, h, http.MethodGet, "/v1/closures/"+sc.ID, nil, "")
	if w.Code != 200 {
		t.Fatalf("get closure status=%d", w.Code)
	}
	// Plan from the frozen closure.
	w = do(t, h, http.MethodPost, "/v1/plans", map[string]any{"scope_id": sc.ID}, "")
	if w.Code != 200 {
		t.Fatalf("plan status=%d body=%s", w.Code, w.Body.String())
	}
	var p planner.Plan
	if err := json.Unmarshal(w.Body.Bytes(), &p); err != nil {
		t.Fatal(err)
	}
	if p.ScopeID != sc.ID || len(p.Order) != 3 {
		t.Fatalf("plan not scoped: %+v", p)
	}
	if _, ok := p.Selections["marketing"]; ok {
		t.Fatal("marketing selected in a billing-scoped plan")
	}
	// Run the plan through the normal run API; it must only restore closure
	// members and remain verifiable.
	w = do(t, h, http.MethodPost, "/v1/runs", map[string]any{"plan_id": p.ID}, "run-key-1")
	if w.Code != 200 {
		t.Fatalf("run status=%d body=%s", w.Code, w.Body.String())
	}
	var run restore.Run
	if err := json.Unmarshal(w.Body.Bytes(), &run); err != nil {
		t.Fatal(err)
	}
	if len(run.Progress) != 3 {
		t.Fatalf("progress=%v", run.Progress)
	}
	w = do(t, h, http.MethodPost, "/v1/runs/"+run.ID+"/verify", nil, "")
	if w.Code != 200 {
		t.Fatalf("verify status=%d body=%s", w.Code, w.Body.String())
	}
}

func TestHTTPRetiredComponentComesBackAsExclusion(t *testing.T) {
	h, _, _, _ := newTestHTTP(t)
	w := do(t, h, http.MethodPost, "/v1/closures", map[string]any{"components": []string{"billing", "legacy_archive"}}, "")
	if w.Code != 200 {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	var sc scope.Closure
	if err := json.Unmarshal(w.Body.Bytes(), &sc); err != nil {
		t.Fatal(err)
	}
	if len(sc.Exclusions) != 1 || sc.Exclusions[0].Component != "legacy_archive" || sc.Exclusions[0].Code != "retired_component" {
		t.Fatalf("exclusions=%+v", sc.Exclusions)
	}
	for _, id := range sc.Components {
		if id == "legacy_archive" {
			t.Fatal("retired component was restored")
		}
	}
}

func TestHTTPUnknownComponentIsRejected(t *testing.T) {
	h, _, _, _ := newTestHTTP(t)
	w := do(t, h, http.MethodPost, "/v1/closures", map[string]any{"components": []string{"billing", "ghost"}}, "")
	if w.Code == 200 {
		t.Fatalf("unknown component accepted: %s", w.Body.String())
	}
}

func TestHTTPLegacyPlanWithoutScopeStillWorks(t *testing.T) {
	h, _, _, _ := newTestHTTP(t)
	// A bare POST with no body keeps the original whole-registry behaviour.
	w := do(t, h, http.MethodPost, "/v1/plans", nil, "")
	if w.Code != 200 {
		t.Fatalf("legacy plan status=%d body=%s", w.Code, w.Body.String())
	}
	var p planner.Plan
	if err := json.Unmarshal(w.Body.Bytes(), &p); err != nil {
		t.Fatal(err)
	}
	if p.ScopeID != "" || len(p.Order) != 4 {
		t.Fatalf("legacy plan changed shape: scope=%q order=%v", p.ScopeID, p.Order)
	}
}

func TestHTTPRetiredRemainsReadableThroughOldRun(t *testing.T) {
	// Retired components cannot be in new closures, but an existing run that
	// materialized one before retirement stays readable via the run API.
	h, _, _, root := newTestHTTP(t)
	// Simulate a historical run directory with a retired-component output.
	runID := "historical-run"
	runRoot := filepath.Join(root, "runs", runID)
	if _, err := h.O.Runs.Journal.Create(runID, "old-plan", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(runRoot, "components"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(runRoot, "components", "legacy_archive.ndjson"),
		[]byte("{\"seq\":1,\"op\":\"put\",\"key\":\"old\"}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// The retired component is still addressable in the historical run even
	// though a fresh closure request excludes it.
	w := do(t, h, http.MethodGet, "/v1/runs/"+runID, nil, "")
	if w.Code != 200 {
		t.Fatalf("historical run status=%d body=%s", w.Code, w.Body.String())
	}
	if _, err := os.Stat(filepath.Join(runRoot, "components", "legacy_archive.ndjson")); err != nil {
		t.Fatalf("retired historical output not retained: %v", err)
	}
	// And a new closure still refuses to restore it.
	w = do(t, h, http.MethodPost, "/v1/closures", map[string]any{"components": []string{"legacy_archive"}}, "")
	if w.Code != 400 {
		t.Fatalf("retired-only request status=%d body=%s", w.Code, w.Body.String())
	}
}

func TestHTTPScopedPlanRejectsUnknownScope(t *testing.T) {
	h, _, _, _ := newTestHTTP(t)
	w := do(t, h, http.MethodPost, "/v1/plans", map[string]any{"scope_id": "deadbeef"}, "")
	if w.Code != 404 {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
}
