package service_test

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
	"restoreclock/service"
	"restoreclock/source"
	"restoreclock/verify"
)

type fixedClock struct{ t time.Time }

func (c fixedClock) Now() time.Time { return c.t }

func writePayload(t *testing.T, path string, lines ...string) string {
	t.Helper()
	var b []byte
	for _, l := range lines {
		b = append(b, l...)
		b = append(b, '\n')
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
	return evidence.DigestBytes(b)
}

// buildService wires a complete orchestrator over a temp data root. The
// returned advanceEvidence function publishes revision 2 (seqs 4..5) for
// every component, simulating new logs arriving after the base drill.
func buildService(t *testing.T) (http.Handler, string, source.Registry, func()) {
	t.Helper()
	root := t.TempDir()
	t0 := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	reg := source.Registry{Generation: 1, CreatedAt: t0, Components: []source.Component{
		{ID: "accounts", Kind: "accounts", Format: 2, Required: true},
		{ID: "ledger", Kind: "ledger", Format: 2, Required: true, Dependencies: []string{"accounts"}},
	}, Barriers: []source.Barrier{{ID: "business", Components: []string{"accounts", "ledger"}}}}
	clock := fixedClock{t: t0}
	regStore := source.NewStore(filepath.Join(root, "registry.json"))
	if err := regStore.Put(0, reg); err != nil {
		t.Fatal(err)
	}
	evStore := evidence.NewStore(filepath.Join(root, "evidence"))
	collect := func(id string, seqs []int) evidence.ComponentEvidence {
		snapPath := filepath.Join(root, "payloads", id+"-snap.ndjson")
		snapLine := componentLine(id, 1, t0, "seed")
		writePayload(t, snapPath, snapLine)
		var segPaths []string
		for _, seq := range seqs[1:] {
			p := filepath.Join(root, "payloads", id+"-"+itoa(seq)+".ndjson")
			line := componentLine(id, seq, t0.Add(time.Duration(seq-1)*time.Minute), "tx"+itoa(seq-1))
			writePayload(t, p, line)
			segPaths = append(segPaths, p)
		}
		e, err := evidence.CollectLocal(evidence.CollectRequest{ComponentID: id, RegistryGeneration: 1, Revision: uint64(seqs[len(seqs)-1]), SnapshotPath: snapPath, SegmentPaths: segPaths, Format: 2, CollectedAt: t0})
		if err != nil {
			t.Fatalf("collect %s: %v", id, err)
		}
		return e
	}
	for _, id := range []string{"accounts", "ledger"} {
		e := collect(id, []int{1, 2, 3})
		e.Revision = 1
		if err := evStore.Put(0, e); err != nil {
			t.Fatal(err)
		}
	}
	journal := restore.NewJournal(filepath.Join(root, "runs"))
	engine := restore.New(journal, nil, clock)
	o := &service.Orchestrator{
		Registry: regStore, Evidence: evStore,
		Plans: planner.Store{Root: filepath.Join(root, "plans")}, Planner: planner.New(clock),
		Runs: engine, Reader: readback.New(clock), Verifier: verify.New(clock),
		Reports:  verify.Store{Root: filepath.Join(root, "reports")},
		Receipts: &service.Receipts{Root: filepath.Join(root, "receipts")},
	}
	advance := func() {
		for _, id := range reg.ActiveIDs() {
			e := collect(id, []int{1, 2, 3, 4, 5})
			e.Revision = 2
			if err := evStore.Put(1, e); err != nil {
				t.Fatal(err)
			}
		}
	}
	return (&service.HTTP{O: o}).Handler(), root, reg, advance
}

func componentLine(component string, seq int, at time.Time, tx string) string {
	switch component {
	case "accounts":
		// Balance stays 100: the seed ledger entry sums to 100, later deltas 0.
		return mustLine(map[string]any{"type": "account", "op": "put", "key": "a1", "id": "a1", "seq": seq, "at": at.Format(time.RFC3339Nano), "tx": tx, "barrier": "business", "balance": 100})
	default:
		key := "e" + itoa(seq)
		delta := 0
		if seq == 1 {
			delta = 100
		}
		return mustLine(map[string]any{"type": "ledger", "op": "put", "key": key, "id": key, "account_id": "a1", "seq": seq, "at": at.Format(time.RFC3339Nano), "tx": tx, "barrier": "business", "delta": delta})
	}
}

func mustLine(m map[string]any) string {
	b, err := json.Marshal(m)
	if err != nil {
		panic(err)
	}
	return string(b)
}

func itoa(n int) string {
	return string(jsonNumber(n))
}

func jsonNumber(n int) []byte {
	b, _ := json.Marshal(n)
	return b
}

func do(t *testing.T, h http.Handler, method, target, key string, body any) (int, map[string]any) {
	t.Helper()
	var r *http.Request
	if body == nil {
		r = httptest.NewRequest(method, target, nil)
	} else {
		b, _ := json.Marshal(body)
		r = httptest.NewRequest(method, target, bytes.NewReader(b))
	}
	if key != "" {
		r.Header.Set("Idempotency-Key", key)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	out := map[string]any{}
	if w.Body.Len() > 0 {
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode %s: %v body=%s", target, err, w.Body.String())
		}
	}
	return w.Code, out
}

func TestHTTPExtendAndChangesFlow(t *testing.T) {
	h, _, reg, advance := buildService(t)

	// Plan and run the base cut.
	code, body := do(t, h, http.MethodPost, "/v1/plans", "", nil)
	if code != 200 {
		t.Fatalf("plan code=%d body=%v", code, body)
	}
	basePlanID, _ := body["id"].(string)
	code, body = do(t, h, http.MethodPost, "/v1/runs", "run-base", map[string]string{"plan_id": basePlanID})
	if code != 200 {
		t.Fatalf("run code=%d body=%v", code, body)
	}
	baseRunID, _ := body["id"].(string)
	code, body = do(t, h, http.MethodPost, "/v1/runs/"+baseRunID+"/verify", "", nil)
	if code != 200 || body["passed"] != true {
		t.Fatalf("verify code=%d body=%v", code, body)
	}

	// New log evidence arrives before the on-call extension request.
	advance()

	// Extend to the later evidence revision.
	code, body = do(t, h, http.MethodPost, "/v1/runs/"+baseRunID+"/extend", "ext-1", nil)
	if code != 200 {
		t.Fatalf("extend code=%d body=%v", code, body)
	}
	extRunID, _ := body["id"].(string)
	if base := body["base_run_id"]; base != baseRunID {
		t.Fatalf("base_run_id=%v", base)
	}

	// Idempotent retry with the same key returns the same run, never a new one.
	code, retry := do(t, h, http.MethodPost, "/v1/runs/"+baseRunID+"/extend", "ext-1", nil)
	if code != 200 || retry["id"] != extRunID {
		t.Fatalf("retry code=%d body=%v", code, retry)
	}

	code, body = do(t, h, http.MethodPost, "/v1/runs/"+extRunID+"/verify", "", nil)
	if code != 200 || body["passed"] != true {
		t.Fatalf("extend verify code=%d body=%v", code, body)
	}

	// Change comparison between the two verified states.
	code, body = do(t, h, http.MethodGet, "/v1/runs/"+extRunID+"/changes?base="+baseRunID, "", nil)
	if code != 200 {
		t.Fatalf("changes code=%d body=%v", code, body)
	}
	if body["base_run_id"] != baseRunID || body["later_run_id"] != extRunID {
		t.Fatalf("change report identity=%v", body)
	}
	if seq, ok := body["later_max_sequence"].(map[string]any); !ok || len(seq) != len(reg.ActiveIDs()) {
		t.Fatalf("later max sequence=%v", body["later_max_sequence"])
	}
}

func TestHTTPExtendRejectsUnverifiedBase(t *testing.T) {
	h, _, _, _ := buildService(t)
	code, body := do(t, h, http.MethodPost, "/v1/plans", "", nil)
	if code != 200 {
		t.Fatal(body)
	}
	planID, _ := body["id"].(string)
	code, body = do(t, h, http.MethodPost, "/v1/runs", "run-x", map[string]string{"plan_id": planID})
	if code != 200 {
		t.Fatal(body)
	}
	runID, _ := body["id"].(string)
	// No verify call: extension must be rejected with a conflict.
	code, body = do(t, h, http.MethodPost, "/v1/runs/"+runID+"/extend", "ext-x", nil)
	if code != 409 {
		t.Fatalf("code=%d body=%v", code, body)
	}
	if body["error"] != "conflict" {
		t.Fatalf("error body=%v", body)
	}
}

func TestHTTPExtendRequiresIdempotencyKey(t *testing.T) {
	h, _, _, _ := buildService(t)
	code, _ := do(t, h, http.MethodPost, "/v1/runs/whatever/extend", "", nil)
	if code != 400 {
		t.Fatalf("code=%d", code)
	}
}
