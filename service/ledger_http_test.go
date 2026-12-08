package service_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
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

func ledgerHTTPEvidence(t *testing.T, dir, id string, rev uint64, at time.Time) evidence.ComponentEvidence {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	segAt := at.Add(time.Minute)
	snap := []byte(fmt.Sprintf("{\"seq\":1,\"at\":%q,\"key\":\"s\"}\n", at.Format(time.RFC3339Nano)))
	seg := []byte(fmt.Sprintf("{\"seq\":2,\"at\":%q,\"key\":\"l\"}\n", segAt.Format(time.RFC3339Nano)))
	sp := filepath.Join(dir, fmt.Sprintf("%s-snap-%d.ndjson", id, rev))
	lp := filepath.Join(dir, fmt.Sprintf("%s-log-%d.ndjson", id, rev))
	if err := os.WriteFile(sp, snap, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(lp, seg, 0o644); err != nil {
		t.Fatal(err)
	}
	return evidence.ComponentEvidence{
		ComponentID: id, RegistryGeneration: 1, Revision: rev, CollectedAt: segAt,
		Snapshot: evidence.Snapshot{ID: fmt.Sprintf("%s-snap-%d", id, rev), ComponentID: id, Generation: 1, At: at, LastSeq: 1, Digest: evidence.DigestBytes(snap), Path: sp, Format: 2},
		Segments: []evidence.Segment{{ID: fmt.Sprintf("%s-seg-%d", id, rev), ComponentID: id, Generation: 1, From: at, Through: segAt, FirstSeq: 2, LastSeq: 2, Digest: evidence.DigestBytes(seg), Path: lp, Format: 2}},
	}
}

func newLedgerHTTPTestHarness(t *testing.T) (*service.HTTP, string) {
	t.Helper()
	root := t.TempDir()
	regStore := source.NewStore(filepath.Join(root, "registry.json"))
	reg := source.Registry{Generation: 1, CreatedAt: time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC),
		Components: []source.Component{{ID: "accounts", Kind: "accounts", Format: 2, Required: true}}}
	if err := regStore.Put(0, reg); err != nil {
		t.Fatal(err)
	}
	orch := &service.Orchestrator{
		Registry: regStore,
		Evidence: evidence.NewStore(filepath.Join(root, "evidence")),
		Plans:    planner.Store{Root: filepath.Join(root, "plans")},
		Planner:  planner.New(nil),
		Runs:     restore.New(restore.NewJournal(filepath.Join(root, "runs")), nil, nil),
		Reader:   readback.New(nil),
		Verifier: verify.New(nil),
		Reports:  verify.Store{Root: filepath.Join(root, "reports")},
		Receipts: &service.Receipts{Root: filepath.Join(root, "receipts")},
	}
	return &service.HTTP{O: orch}, root
}

func ledgerServeJSON(t *testing.T, h *service.HTTP, method, target string, body any, key string) *httptest.ResponseRecorder {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		rdr = bytes.NewReader(b)
	}
	req := httptest.NewRequest(method, target, rdr)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	rec := httptest.NewRecorder()
	h.Handler().ServeHTTP(rec, req)
	return rec
}

func ledgerDecodeBody(t *testing.T, rec *httptest.ResponseRecorder, v any) {
	t.Helper()
	if err := json.Unmarshal(rec.Body.Bytes(), v); err != nil {
		t.Fatalf("decode status=%d: %v; body=%s", rec.Code, err, rec.Body.String())
	}
}

func TestHTTPEvidenceLedgerLineageRebuildAndIsolation(t *testing.T) {
	h, root := newLedgerHTTPTestHarness(t)
	at := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	e1 := ledgerHTTPEvidence(t, filepath.Join(root, "payloads"), "accounts", 1, at)

	rec := ledgerServeJSON(t, h, http.MethodPost, "/v1/evidence", map[string]any{
		"expected": 0, "reason": "initial ingest", "batch_id": "batch-001", "evidence": e1,
	}, "key-1")
	if rec.Code != http.StatusOK {
		t.Fatalf("ingest status=%d body=%s", rec.Code, rec.Body.String())
	}
	var ingestResp struct {
		Reused bool            `json:"reused"`
		Entry  *evidence.Entry `json:"entry"`
	}
	ledgerDecodeBody(t, rec, &ingestResp)
	if ingestResp.Reused || ingestResp.Entry == nil || ingestResp.Entry.RecordDigest == "" || ingestResp.Entry.Seq != 1 {
		t.Fatalf("unexpected ingest response: %+v", ingestResp)
	}
	if ingestResp.Entry.Operation != evidence.OpReplace || ingestResp.Entry.BatchID != "batch-001" {
		t.Fatalf("entry not bound to operation/batch: %+v", ingestResp.Entry)
	}

	// Same idempotency key + canonical request replays without appending.
	rec = ledgerServeJSON(t, h, http.MethodPost, "/v1/evidence", map[string]any{
		"expected": 0, "reason": "initial ingest", "batch_id": "batch-001", "evidence": e1,
	}, "key-1")
	if rec.Code != http.StatusOK {
		t.Fatalf("replay status=%d body=%s", rec.Code, rec.Body.String())
	}
	var replayResp struct {
		Reused bool            `json:"reused"`
		Entry  *evidence.Entry `json:"entry"`
	}
	ledgerDecodeBody(t, rec, &replayResp)
	if !replayResp.Reused || replayResp.Entry != nil {
		t.Fatalf("idempotent replay must reuse and not append: %+v", replayResp)
	}

	// Lineage overview carries operation/reason/batch and a healthy pointer.
	rec = ledgerServeJSON(t, h, http.MethodGet, "/v1/evidence", nil, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET evidence status=%d body=%s", rec.Code, rec.Body.String())
	}
	var report evidence.Report
	ledgerDecodeBody(t, rec, &report)
	if len(report.Components) != 1 {
		t.Fatalf("report components=%d", len(report.Components))
	}
	cr := report.Components[0]
	if !cr.Healthy || !cr.PointerOK || cr.FirstBreak != nil || len(cr.Nodes) != 1 {
		t.Fatalf("lineage report wrong: %+v", cr)
	}
	if cr.Nodes[0].Operation != string(evidence.OpReplace) || cr.Nodes[0].BatchID != "batch-001" || cr.Nodes[0].Reason != "initial ingest" {
		t.Fatalf("lineage node provenance wrong: %+v", cr.Nodes[0])
	}

	rec = ledgerServeJSON(t, h, http.MethodGet, "/v1/evidence/accounts/ledger", nil, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET ledger status=%d body=%s", rec.Code, rec.Body.String())
	}
	var one evidence.ComponentReport
	ledgerDecodeBody(t, rec, &one)
	if one.ComponentID != "accounts" || !one.Healthy || len(one.Nodes) != 1 {
		t.Fatalf("component ledger report wrong: %+v", one)
	}

	// Plan identity before and after index rebuild must be identical.
	rec = ledgerServeJSON(t, h, http.MethodPost, "/v1/plans", nil, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("create plan status=%d body=%s", rec.Code, rec.Body.String())
	}
	var p1 planner.Plan
	ledgerDecodeBody(t, rec, &p1)
	if p1.ID == "" || !p1.Cut.Equal(at.Add(time.Minute)) {
		t.Fatalf("plan wrong: id=%s cut=%s", p1.ID, p1.Cut)
	}

	rec = ledgerServeJSON(t, h, http.MethodPost, "/v1/evidence/rebuild", map[string]any{}, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("rebuild status=%d body=%s", rec.Code, rec.Body.String())
	}
	var rebuilt evidence.Report
	ledgerDecodeBody(t, rec, &rebuilt)
	if rebuilt.HasBreaks() {
		t.Fatalf("rebuild reported breaks: %+v", rebuilt)
	}

	rec = ledgerServeJSON(t, h, http.MethodPost, "/v1/plans", nil, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("recreate plan status=%d body=%s", rec.Code, rec.Body.String())
	}
	var p2 planner.Plan
	ledgerDecodeBody(t, rec, &p2)
	if p2.ID != p1.ID {
		t.Fatalf("rebuild changed plan identity: %s -> %s", p1.ID, p2.ID)
	}

	// Corrupt the committed ledger record: the component is isolated and the
	// plan endpoint reports a structured no-common-cut with the first break.
	corrupt := filepath.Join(root, "evidence", "accounts", "ledger", "00000000000000000001.json")
	if err := os.WriteFile(corrupt, []byte("corrupt"), 0o644); err != nil {
		t.Fatal(err)
	}
	rec = ledgerServeJSON(t, h, http.MethodGet, "/v1/evidence/accounts/ledger", nil, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("corrupt ledger GET status=%d", rec.Code)
	}
	var broken evidence.ComponentReport
	ledgerDecodeBody(t, rec, &broken)
	if broken.FirstBreak == nil || broken.FirstBreak.Code != "corrupt_json" || broken.FirstBreak.Position != 1 {
		t.Fatalf("first break not surfaced over HTTP: %+v", broken.FirstBreak)
	}

	rec = ledgerServeJSON(t, h, http.MethodPost, "/v1/plans", nil, "")
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 after chain break, got %d body=%s", rec.Code, rec.Body.String())
	}
	var problem struct {
		Error   string `json:"error"`
		Reasons []struct {
			Component string `json:"component"`
			Code      string `json:"code"`
			Detail    string `json:"detail"`
		} `json:"reasons"`
	}
	ledgerDecodeBody(t, rec, &problem)
	if problem.Error != "no_common_cut" {
		t.Fatalf("unexpected error code: %s", problem.Error)
	}
	found := false
	for _, r := range problem.Reasons {
		if r.Component == "accounts" && r.Code == "evidence_chain_broken" && ledgerContains(r.Detail, "corrupt_json") {
			found = true
		}
	}
	if !found {
		t.Fatalf("chain-break reason missing from 422: %+v", problem.Reasons)
	}
}

func TestHTTPEvidenceRevokeAppendsLinkedRevocation(t *testing.T) {
	h, _ := newLedgerHTTPTestHarness(t)
	at := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	e1 := ledgerHTTPEvidence(t, filepath.Join(t.TempDir(), "payloads"), "accounts", 1, at)

	rec := ledgerServeJSON(t, h, http.MethodPost, "/v1/evidence", map[string]any{
		"expected": 0, "reason": "good batch", "evidence": e1,
	}, "revoke-key")
	if rec.Code != http.StatusOK {
		t.Fatalf("ingest status=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = ledgerServeJSON(t, h, http.MethodPost, "/v1/evidence/accounts/revoke", map[string]any{
		"expected": 1, "reason": "audit failure on batch",
	}, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("revoke status=%d body=%s", rec.Code, rec.Body.String())
	}
	var revoked evidence.ComponentEvidence
	ledgerDecodeBody(t, rec, &revoked)
	if !revoked.Revoked || revoked.Revision != 2 || revoked.RevokeReason != "audit failure on batch" {
		t.Fatalf("revoke response wrong: %+v", revoked)
	}

	rec = ledgerServeJSON(t, h, http.MethodGet, "/v1/evidence/accounts/ledger", nil, "")
	var cr evidence.ComponentReport
	ledgerDecodeBody(t, rec, &cr)
	if cr.FirstBreak != nil || len(cr.Nodes) != 2 {
		t.Fatalf("revoke lineage report wrong: %+v", cr)
	}
	if cr.Nodes[1].Operation != string(evidence.OpRevoke) || cr.Nodes[1].Reason != "audit failure on batch" {
		t.Fatalf("revoke node not bound: %+v", cr.Nodes[1])
	}
	if cr.Head.Revision != 2 {
		t.Fatalf("head revision=%d want 2", cr.Head.Revision)
	}

	// A revoked head cannot participate in a common cut; planner explains it.
	rec = ledgerServeJSON(t, h, http.MethodPost, "/v1/plans", nil, "")
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 for revoked evidence, got %d body=%s", rec.Code, rec.Body.String())
	}
	var problem struct {
		Reasons []struct {
			Code   string `json:"code"`
			Detail string `json:"detail"`
		} `json:"reasons"`
	}
	ledgerDecodeBody(t, rec, &problem)
	found := false
	for _, r := range problem.Reasons {
		if r.Code == "revoked_evidence" && ledgerContains(r.Detail, "audit failure on batch") {
			found = true
		}
	}
	if !found {
		t.Fatalf("revoked reason missing: %+v", problem.Reasons)
	}
}

func ledgerContains(s, sub string) bool {
	return bytes.Contains([]byte(s), []byte(sub))
}
