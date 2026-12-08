package verify_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"restoreclock/verify"
)

func sampleReport(runID, id string, passed bool, at time.Time, view string) verify.Report {
	return verify.Report{
		ID:         id,
		RunID:      runID,
		PlanID:     "plan-1",
		VerifiedAt: at,
		Passed:     passed,
		ViewDigest: view,
		Checks: []verify.Check{
			{Code: "run_state", Passed: true, Detail: "ok"},
			{Code: "balance:a1", Passed: passed, Detail: "balance mismatch"},
		},
	}
}

func TestAttemptLedgerAppendLatestAndViewLookup(t *testing.T) {
	store := verify.Store{Root: t.TempDir()}
	h, err := store.LoadHistory("run-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(h.Attempts) != 0 {
		t.Fatalf("empty ledger expected, got %d", len(h.Attempts))
	}

	t1 := time.Date(2026, 12, 8, 1, 0, 0, 0, time.UTC)
	r1 := sampleReport("run-1", "report-failed", false, t1, "view-bad")
	if err := store.Put(r1); err != nil {
		t.Fatal(err)
	}
	a1, err := store.AppendAttempt(verify.Attempt{
		RunID: "run-1", PlanID: "plan-1", ReportID: r1.ID,
		ViewDigest: r1.ViewDigest, Conclusion: verify.ConclusionFailed, Passed: false,
		FailedChecks: verify.FailedCheckCodes(r1), CreatedAt: r1.VerifiedAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(a1.Attempts) != 1 || a1.Attempts[0].Seq != 1 || a1.Attempts[0].ID != "att-000001" {
		t.Fatalf("unexpected first attempt: %+v", a1.Attempts)
	}
	if a1.Attempts[0].Conclusion != verify.ConclusionFailed || a1.Attempts[0].Passed {
		t.Fatal("first attempt must record failure")
	}

	// Same report append is idempotent.
	if h2, err := store.AppendAttempt(a1.Attempts[0]); err != nil || len(h2.Attempts) != 1 {
		t.Fatalf("duplicate report append must be no-op: h=%+v err=%v", h2, err)
	}

	t2 := t1.Add(time.Minute)
	r2 := sampleReport("run-1", "report-passed", true, t2, "view-good")
	if err := store.Put(r2); err != nil {
		t.Fatal(err)
	}
	h3, err := store.AppendAttempt(verify.Attempt{
		RunID: "run-1", PlanID: "plan-1", ReportID: r2.ID,
		ViewDigest: r2.ViewDigest, Conclusion: verify.ConclusionPassed, Passed: true,
		CreatedAt: r2.VerifiedAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	latest, ok := h3.Latest()
	if !ok || latest.ReportID != r2.ID || latest.Seq != 2 || latest.ID != "att-000002" {
		t.Fatalf("latest mismatch: %+v ok=%v", latest, ok)
	}
	got, ok, err := store.FindAttemptByView("run-1", "view-bad")
	if err != nil || !ok || got.ReportID != r1.ID {
		t.Fatalf("view lookup failed: %+v ok=%v err=%v", got, ok, err)
	}
	if _, ok, err := store.FindAttemptByView("run-1", "view-missing"); err != nil || ok {
		t.Fatal("unknown view must not match")
	}

	// Both immutable reports survive; the failed report is not overwritten.
	bad, err := store.LoadReport("run-1", "report-failed")
	if err != nil {
		t.Fatal(err)
	}
	if bad.Passed {
		t.Fatal("old failed report was mutated/overwritten")
	}
	good, err := store.LoadReport("run-1", "report-passed")
	if err != nil || !good.Passed {
		t.Fatalf("new passed report missing: %+v err=%v", good, err)
	}
	entries, _ := os.ReadDir(filepath.Join(store.Root, "run-1"))
	jsonFiles := 0
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".json" {
			jsonFiles++
		}
	}
	// attempts.json + two reports = 3 JSON files.
	if jsonFiles != 3 {
		t.Fatalf("expected 3 json artifacts, got %d: %v", jsonFiles, entries)
	}
}

func TestReconcileBackfillsOrphanReportsDeterministically(t *testing.T) {
	store := verify.Store{Root: t.TempDir()}
	base := time.Date(2026, 12, 8, 2, 0, 0, 0, time.UTC)
	// Write reports out of order (later conclusion first on disk) to prove
	// reconciliation orders by verified_at then report id.
	rPass := sampleReport("run-x", "zzz-pass", true, base.Add(2*time.Minute), "v2")
	rFail := sampleReport("run-x", "aaa-fail", false, base, "v1")
	rMid := sampleReport("run-x", "mmm-mid", false, base.Add(time.Minute), "v1")
	for _, r := range []verify.Report{rPass, rFail, rMid} {
		if err := store.Put(r); err != nil {
			t.Fatal(err)
		}
	}
	// Simulate a crash after all three reports landed but before the ledger
	// existed / before run state advanced.
	h, err := store.ReconcileRun("run-x")
	if err != nil {
		t.Fatal(err)
	}
	if len(h.Attempts) != 3 {
		t.Fatalf("want 3 backfilled attempts, got %d", len(h.Attempts))
	}
	wantOrder := []string{"aaa-fail", "mmm-mid", "zzz-pass"}
	for i, want := range wantOrder {
		a := h.Attempts[i]
		if a.ReportID != want {
			t.Fatalf("attempt %d report=%s want %s", i, a.ReportID, want)
		}
		if a.Seq != i+1 {
			t.Fatalf("attempt %d seq=%d want %d", i, a.Seq, i+1)
		}
		if a.CreatedAt != mustReportTime(t, &store, "run-x", want) {
			t.Fatalf("backfilled created_at must equal report verified_at for %s", want)
		}
	}
	if h.Attempts[0].ID != "att-000001" || h.Attempts[1].ID != "att-000002" || h.Attempts[2].ID != "att-000003" {
		t.Fatalf("deterministic attempt ids wrong: %+v", h.Attempts)
	}
	if h.Attempts[0].Conclusion != verify.ConclusionFailed || h.Attempts[2].Conclusion != verify.ConclusionPassed {
		t.Fatal("backfilled conclusions wrong")
	}
	if codes := h.Attempts[0].FailedChecks; len(codes) != 1 || codes[0] != "balance:a1" {
		t.Fatalf("failed checks not backfilled: %v", codes)
	}

	// Reconcile again: idempotent, same ledger contents, no duplicates.
	h2, err := store.ReconcileRun("run-x")
	if err != nil {
		t.Fatal(err)
	}
	if len(h2.Attempts) != 3 {
		t.Fatalf("reconcile must be idempotent, got %d attempts", len(h2.Attempts))
	}
	for i := range h.Attempts {
		if h2.Attempts[i].ID != h.Attempts[i].ID || h2.Attempts[i].ReportID != h.Attempts[i].ReportID {
			t.Fatalf("reconcile changed attempt %d: %+v vs %+v", i, h2.Attempts[i], h.Attempts[i])
		}
	}
	// A fresh Store handle on the same root (process restart) sees the ledger.
	restarted := verify.Store{Root: store.Root}
	h3, err := restarted.LoadHistory("run-x")
	if err != nil || len(h3.Attempts) != 3 {
		t.Fatalf("ledger not durable across restart: h=%+v err=%v", h3, err)
	}
}

func TestReconcileLeavesExistingLedgerAndIgnoresTempFiles(t *testing.T) {
	store := verify.Store{Root: t.TempDir()}
	r := sampleReport("run-y", "r1", true, time.Now().UTC(), "dv")
	if err := store.Put(r); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AppendAttempt(verify.Attempt{
		RunID: "run-y", ReportID: "r1", ViewDigest: "dv",
		Conclusion: verify.ConclusionPassed, Passed: true, CreatedAt: r.VerifiedAt,
	}); err != nil {
		t.Fatal(err)
	}
	// Leftover temp publication file from a crashed write must be ignored.
	dir := filepath.Join(store.Root, "run-y")
	if err := os.WriteFile(filepath.Join(dir, ".report-leftover"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	h, err := store.ReconcileRun("run-y")
	if err != nil {
		t.Fatal(err)
	}
	if len(h.Attempts) != 1 || h.Attempts[0].ID != "att-000001" {
		t.Fatalf("existing ledger must not be rewritten/extended: %+v", h.Attempts)
	}
}

func TestFingerprintViewStableAcrossReadAt(t *testing.T) {
	v1 := testView()
	v2 := testView()
	v2.ReadAt = v1.ReadAt.Add(99 * time.Hour)
	if verify.FingerprintView(v1) != verify.FingerprintView(v2) {
		t.Fatal("ReadAt stamp must not affect view fingerprint")
	}
	v3 := testView()
	a := v3.Accounts["a1"]
	a.Balance = 999
	v3.Accounts["a1"] = a
	if verify.FingerprintView(v1) == verify.FingerprintView(v3) {
		t.Fatal("changed view content must change fingerprint")
	}
}

func mustReportTime(t *testing.T, s *verify.Store, run, id string) time.Time {
	t.Helper()
	r, err := s.LoadReport(run, id)
	if err != nil {
		t.Fatal(err)
	}
	return r.VerifiedAt
}
