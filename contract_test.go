package restoreclock_test

import (
	"context"
	"encoding/json"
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

type contractEnv struct {
	O      *service.Orchestrator
	Root   string
	Reg    source.Registry
	Plan   planner.Plan
	Clock  *fixedClock
	Server *httptest.Server
}

func newContractEnv(t *testing.T) *contractEnv {
	t.Helper()
	root := t.TempDir()
	reg, all, t2 := buildFixture(t, root)
	clock := &fixedClock{t: t2}
	p, err := planner.New(clock).Build(reg, all)
	if err != nil {
		t.Fatal(err)
	}
	plans := planner.Store{Root: filepath.Join(root, "plans")}
	if err := plans.Put(p); err != nil {
		t.Fatal(err)
	}
	regStore := source.NewStore(filepath.Join(root, "registry.json"))
	if err := regStore.Put(0, reg); err != nil {
		t.Fatal(err)
	}
	journal := restore.NewJournal(filepath.Join(root, "runs"))
	engine := restore.New(journal, nil, clock)
	o := &service.Orchestrator{
		Registry: regStore,
		Evidence: evidence.NewStore(filepath.Join(root, "evidence")),
		Plans:    plans,
		Planner:  planner.New(clock),
		Runs:     engine,
		Reader:   readback.New(clock),
		Verifier: verify.New(clock),
		Reports:  verify.Store{Root: filepath.Join(root, "reports")},
		Receipts: &service.Receipts{Root: filepath.Join(root, "receipts")},
	}
	srv := httptest.NewServer((&service.HTTP{O: o}).Handler())
	t.Cleanup(srv.Close)
	return &contractEnv{O: o, Root: root, Reg: reg, Plan: p, Clock: clock, Server: srv}
}

func (e *contractEnv) startRun(t *testing.T, id string) restore.Run {
	t.Helper()
	run, err := e.O.Runs.Start(context.Background(), id, e.Plan)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != restore.Restored {
		t.Fatalf("start status=%s", run.Status)
	}
	return run
}

func httpGetJSON(t *testing.T, url string) (int, map[string]any) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if len(b) > 0 {
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatalf("decode %s: %v body=%s", url, err, b)
		}
	}
	return resp.StatusCode, m
}

func httpPostJSON(t *testing.T, url string) (int, map[string]any) {
	t.Helper()
	resp, err := http.Post(url, "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if len(b) > 0 {
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatalf("decode %s: %v body=%s", url, err, b)
		}
	}
	return resp.StatusCode, m
}

func verificationBlock(t *testing.T, m map[string]any) map[string]any {
	t.Helper()
	v, ok := m["verification"].(map[string]any)
	if !ok {
		t.Fatalf("response has no verification block: %+v", m)
	}
	return v
}

// The API must distinguish never-verified from latest-passed and latest-failed,
// and repeated verification of the same view must reuse one conclusion.
func TestContractThreeStatesAndSameViewReuse(t *testing.T) {
	env := newContractEnv(t)
	ctx := context.Background()
	run := env.startRun(t, "contract-good")

	// State 1: restored but never verified.
	got, err := env.O.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != restore.Restored {
		t.Fatalf("before verify status=%s", got.Status)
	}
	if got.Verification.State != restore.VerificationUnverified || got.Verification.Ready {
		t.Fatalf("before verify contract=%+v", got.Verification)
	}
	if got.Usable() {
		t.Fatal("unverified run must not be usable")
	}
	status, m := httpGetJSON(t, env.Server.URL+"/v1/runs/"+run.ID)
	if status != 200 {
		t.Fatalf("GET run status=%d", status)
	}
	if m["status"] != "RESTORED" {
		t.Fatalf("http status=%v", m["status"])
	}
	vb := verificationBlock(t, m)
	if vb["state"] != "UNVERIFIED" || vb["ready"] != false {
		t.Fatalf("http verification block=%+v", vb)
	}

	// First verification passes and advances the contract to READY.
	report, err := env.O.VerifyRun(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Passed || report.ID == "" || report.ViewDigest == "" {
		t.Fatalf("unexpected report: %+v", report)
	}
	got, err = env.O.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != restore.Ready {
		t.Fatalf("after pass status=%s", got.Status)
	}
	if got.Verification.State != restore.VerificationPassed || !got.Verification.Ready || !got.Usable() {
		t.Fatalf("after pass contract=%+v", got.Verification)
	}
	if got.Verification.AttemptCount != 1 || got.Verification.LatestReportID != report.ID {
		t.Fatalf("projection mismatch: %+v", got.Verification)
	}
	status, m = httpGetJSON(t, env.Server.URL+"/v1/runs/"+run.ID)
	if status != 200 || m["status"] != "READY" {
		t.Fatalf("GET after pass status=%d body=%v", status, m)
	}
	vb = verificationBlock(t, m)
	if vb["state"] != "PASSED" || vb["ready"] != true || vb["attempt_count"].(float64) != 1 {
		t.Fatalf("http verification block=%+v", vb)
	}

	// Contract endpoint exposes history and the latest report.
	status, cm := httpGetJSON(t, env.Server.URL+"/v1/runs/"+run.ID+"/verify")
	if status != 200 {
		t.Fatalf("GET verify contract status=%d", status)
	}
	hist, ok := cm["history"].(map[string]any)
	if !ok {
		t.Fatalf("contract missing history: %+v", cm)
	}
	attempts, _ := hist["attempts"].([]any)
	if len(attempts) != 1 {
		t.Fatalf("history attempts=%d want 1", len(attempts))
	}
	latest := cm["latest"].(map[string]any)
	if latest["report_id"] != report.ID || latest["conclusion"] != "PASSED" {
		t.Fatalf("latest attempt=%+v", latest)
	}
	repBody := cm["report"].(map[string]any)
	if repBody["id"] != report.ID || repBody["passed"] != true {
		t.Fatalf("latest report=%+v", repBody)
	}

	// Repeating the same view reuses the conclusion: same report identity,
	// no new attempt, and the HTTP POST returns the identical conclusion.
	again, err := env.O.VerifyRun(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if again.ID != report.ID {
		t.Fatalf("same view produced new report %s != %s", again.ID, report.ID)
	}
	contract, err := env.O.VerifyContract(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(contract.History.Attempts) != 1 {
		t.Fatalf("same-view repeat appended attempt: %d", len(contract.History.Attempts))
	}
	status, pm := httpPostJSON(t, env.Server.URL+"/v1/runs/"+run.ID+"/verify")
	if status != 200 || pm["id"] != report.ID || pm["passed"] != true {
		t.Fatalf("HTTP repeat verify status=%d body=%v", status, pm)
	}
}

// A proven-inconsistent latest conclusion must not be READY, must be visible
// through the API as FAILED (distinct from never-verified), and repeating the
// same bad view reuses the failed conclusion.
func TestFailedConclusionIsNotReadyAndReused(t *testing.T) {
	env := newContractEnv(t)
	ctx := context.Background()
	run := env.startRun(t, "contract-bad")

	// Rewrite the registry topology so the plan order no longer matches the
	// active dependency order: ledger becomes a root and accounts depends on
	// ledger. The graph stays valid and all data checks still pass.
	bad := env.Reg
	bad.Generation = 2
	for i := range bad.Components {
		switch bad.Components[i].ID {
		case "accounts":
			bad.Components[i].Dependencies = []string{"ledger"}
		case "ledger":
			bad.Components[i].Dependencies = nil
		}
	}
	env.writeRegistry(t, bad)

	report, err := env.O.VerifyRun(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if report.Passed {
		t.Fatalf("registry topology mismatch should fail verification: %+v", report.Checks)
	}
	var failedCode string
	for _, c := range report.Checks {
		if c.Code == "dependency_order" && !c.Passed {
			failedCode = c.Code
		}
	}
	if failedCode == "" {
		t.Fatalf("expected dependency_order failure, checks=%+v", report.Checks)
	}

	got, err := env.O.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != restore.Restored {
		t.Fatalf("failed conclusion must leave run at RESTORED, got %s", got.Status)
	}
	if got.Verification.State != restore.VerificationFailed || got.Verification.Ready || got.Verification.Passed {
		t.Fatalf("failed projection=%+v", got.Verification)
	}
	if got.Usable() {
		t.Fatal("failed verification must not be usable/READY")
	}
	if got.Verification.LatestReportID != report.ID || got.Verification.AttemptCount != 1 {
		t.Fatalf("projection=%+v", got.Verification)
	}

	// The API now distinguishes this run from a never-verified one.
	status, m := httpGetJSON(t, env.Server.URL+"/v1/runs/"+run.ID)
	if status != 200 || m["status"] != "RESTORED" {
		t.Fatalf("GET failed run status=%d body=%v", status, m)
	}
	vb := verificationBlock(t, m)
	if vb["state"] != "FAILED" || vb["ready"] != false {
		t.Fatalf("http failed verification block=%+v", vb)
	}
	status, cm := httpGetJSON(t, env.Server.URL+"/v1/runs/"+run.ID+"/verify")
	if status != 200 {
		t.Fatalf("GET contract status=%d", status)
	}
	latest := cm["latest"].(map[string]any)
	if latest["conclusion"] != "FAILED" || latest["report_id"] != report.ID {
		t.Fatalf("latest failed attempt=%+v", latest)
	}
	failedChecks := latest["failed_checks"].([]any)
	if len(failedChecks) != 1 || failedChecks[0] != "dependency_order" {
		t.Fatalf("failed_checks=%v", failedChecks)
	}

	// Repeating the same view reuses the failed conclusion (no new report).
	again, err := env.O.VerifyRun(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if again.ID != report.ID || again.Passed {
		t.Fatalf("same bad view must reuse failed report: %+v", again)
	}
	contract, err := env.O.VerifyContract(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(contract.History.Attempts) != 1 {
		t.Fatalf("failed-view repeat appended attempt: %d", len(contract.History.Attempts))
	}
}

// Crash window 1: the report is durable but the attempt ledger and run
// projection were never advanced. A fresh process (new orchestrator over the
// same files) must reconcile deterministically to READY.
func TestRecoverAfterReportPersistedBeforeStateAdvance(t *testing.T) {
	env := newContractEnv(t)
	ctx := context.Background()
	run := env.startRun(t, "crash-report")

	// Perform the evaluation + report publication exactly as VerifyRun does,
	// then stop before ledger append and run projection (simulated loss).
	p := env.Plan
	r, err := env.O.Runs.Journal.Load(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	reg, err := env.O.Registry.Load()
	if err != nil {
		t.Fatal(err)
	}
	view, err := env.O.Reader.Read(r, p)
	if err != nil {
		t.Fatal(err)
	}
	report, err := env.O.Verifier.Verify(reg, p, r, view)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Passed {
		t.Fatalf("fixture should verify cleanly: %+v", report.Checks)
	}
	if err := env.O.Reports.Put(report); err != nil {
		t.Fatal(err)
	}

	// On-disk run contract is still the pre-verify RESTORED/UNVERIFIED state.
	disk, err := restore.NewJournal(filepath.Join(env.Root, "runs")).Load(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if disk.Status != restore.Restored || disk.Verification.State != restore.VerificationUnverified {
		t.Fatalf("pre-crash run state unexpected: status=%s verification=%+v", disk.Status, disk.Verification)
	}

	// Restart: new handles over the same state root.
	recovered := newRestartedOrchestrator(t, env.Root)
	got, err := recovered.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != restore.Ready {
		t.Fatalf("recovery status=%s want READY", got.Status)
	}
	if got.Verification.State != restore.VerificationPassed || !got.Verification.Ready {
		t.Fatalf("recovery projection=%+v", got.Verification)
	}
	if got.Verification.LatestReportID != report.ID || got.Verification.LatestAttemptID != "att-000001" {
		t.Fatalf("recovery pointers=%+v report=%s", got.Verification, report.ID)
	}
	hist, err := recovered.Reports.LoadHistory(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(hist.Attempts) != 1 || hist.Attempts[0].ReportID != report.ID {
		t.Fatalf("backfilled ledger=%+v", hist.Attempts)
	}

	// Recovery is deterministic and idempotent across further restarts/GETs.
	again, err := newRestartedOrchestrator(t, env.Root).GetRun(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if again.Status != restore.Ready || again.Verification.LatestAttemptID != "att-000001" || again.Verification.AttemptCount != 1 {
		t.Fatalf("second recovery diverged: %+v", again.Verification)
	}
	// Startup sweep also converges.
	runs, err := newRestartedOrchestrator(t, env.Root).RecoverAll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1 || runs[0].Status != restore.Ready {
		t.Fatalf("RecoverAll=%+v err=%v", runs, err)
	}
	// The HTTP read path after restart performs the same recovery.
	srv := httptest.NewServer((&service.HTTP{O: recovered}).Handler())
	defer srv.Close()
	status, m := httpGetJSON(t, srv.URL+"/v1/runs/"+run.ID)
	if status != 200 || m["status"] != "READY" {
		t.Fatalf("http recovery status=%d body=%v", status, m)
	}
}

// Crash window 2: the ledger was appended but the run journal update did not
// happen; recovery projects the latest (failed) conclusion and must not
// promote to READY. A later repaired-view attempt passes and keeps the old
// failed report on disk.
func TestRecoverAfterLedgerBeforeStateAdvanceAndRerunKeepsReports(t *testing.T) {
	env := newContractEnv(t)
	ctx := context.Background()
	run := env.startRun(t, "crash-ledger")

	bad := env.Reg
	bad.Generation = 2
	for i := range bad.Components {
		switch bad.Components[i].ID {
		case "accounts":
			bad.Components[i].Dependencies = []string{"ledger"}
		case "ledger":
			bad.Components[i].Dependencies = nil
		}
	}
	env.writeRegistry(t, bad)
	reg, err := env.O.Registry.Load()
	if err != nil {
		t.Fatal(err)
	}
	r, err := env.O.Runs.Journal.Load(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	view, err := env.O.Reader.Read(r, env.Plan)
	if err != nil {
		t.Fatal(err)
	}
	failedReport, err := env.O.Verifier.Verify(reg, env.Plan, r, view)
	if err != nil {
		t.Fatal(err)
	}
	if failedReport.Passed {
		t.Fatal("expected failed report from topology mismatch")
	}
	if err := env.O.Reports.Put(failedReport); err != nil {
		t.Fatal(err)
	}
	failedAttempt := verify.Attempt{
		RunID: run.ID, PlanID: env.Plan.ID, ReportID: failedReport.ID,
		ViewDigest: failedReport.ViewDigest, Conclusion: verify.ConclusionFailed, Passed: false,
		FailedChecks: verify.FailedCheckCodes(failedReport), CreatedAt: failedReport.VerifiedAt,
	}
	if _, err := env.O.Reports.AppendAttempt(failedAttempt); err != nil {
		t.Fatal(err)
	}
	// Deliberately do NOT call ApplyVerification: the process is lost
	// between ledger publication and run-state advancement. The run.json
	// remains RESTORED/UNVERIFIED.
	disk, err := restore.NewJournal(filepath.Join(env.Root, "runs")).Load(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if disk.Verification.State != restore.VerificationUnverified {
		t.Fatalf("stale run should still be unverified, got %+v", disk.Verification)
	}

	recovered := newRestartedOrchestrator(t, env.Root)
	got, err := recovered.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != restore.Restored || got.Verification.State != restore.VerificationFailed || got.Verification.Ready {
		t.Fatalf("failed-window recovery=%s %+v", got.Status, got.Verification)
	}

	// After repair, a new verification against a changed (repaired) view
	// records a passing conclusion. The old failed report must remain.
	passedReport := verify.Report{
		ID:         "repaired-view-pass",
		RunID:      run.ID,
		PlanID:     env.Plan.ID,
		VerifiedAt: failedReport.VerifiedAt.Add(5 * time.Minute),
		Passed:     true,
		ViewDigest: "view-repaired-digest",
		Checks:     []verify.Check{{Code: "run_state", Passed: true, Detail: "ok"}},
	}
	if err := recovered.Reports.Put(passedReport); err != nil {
		t.Fatal(err)
	}
	if _, err := recovered.Reports.AppendAttempt(verify.Attempt{
		RunID: run.ID, PlanID: env.Plan.ID, ReportID: passedReport.ID,
		ViewDigest: passedReport.ViewDigest, Conclusion: verify.ConclusionPassed, Passed: true,
		CreatedAt: passedReport.VerifiedAt,
	}); err != nil {
		t.Fatal(err)
	}
	got, err = recovered.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != restore.Ready || got.Verification.State != restore.VerificationPassed {
		t.Fatalf("post-repair projection=%s %+v", got.Status, got.Verification)
	}
	if got.Verification.AttemptCount != 2 || got.Verification.LatestReportID != passedReport.ID {
		t.Fatalf("latest projection wrong: %+v", got.Verification)
	}

	// Both reports are on disk and the old failed one is unchanged.
	old, err := recovered.Reports.LoadReport(run.ID, failedReport.ID)
	if err != nil {
		t.Fatal(err)
	}
	if old.Passed {
		t.Fatal("old failed report was overwritten by the passing re-verification")
	}
	new, err := recovered.Reports.LoadReport(run.ID, passedReport.ID)
	if err != nil || !new.Passed {
		t.Fatalf("new passing report missing: %+v err=%v", new, err)
	}
	hist, err := recovered.Reports.LoadHistory(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(hist.Attempts) != 2 || hist.Attempts[0].Conclusion != verify.ConclusionFailed || hist.Attempts[1].Conclusion != verify.ConclusionPassed {
		t.Fatalf("history order/conclusions wrong: %+v", hist.Attempts)
	}
}

func (e *contractEnv) writeRegistry(t *testing.T, reg source.Registry) {
	t.Helper()
	b, err := json.MarshalIndent(source.Envelope{Format: source.CurrentFormat, Registry: reg}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(e.Root, "registry.json")
	if err := os.WriteFile(path, append(b, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}

// newRestartedOrchestrator builds a fresh Orchestrator over an existing state
// root, mimicking a process restart: all in-memory state is gone and every
// contract fact is read from disk.
func newRestartedOrchestrator(t *testing.T, root string) *service.Orchestrator {
	t.Helper()
	journal := restore.NewJournal(filepath.Join(root, "runs"))
	return &service.Orchestrator{
		Registry: source.NewStore(filepath.Join(root, "registry.json")),
		Evidence: evidence.NewStore(filepath.Join(root, "evidence")),
		Plans:    planner.Store{Root: filepath.Join(root, "plans")},
		Planner:  planner.New(nil),
		Runs:     restore.New(journal, nil, nil),
		Reader:   readback.New(nil),
		Verifier: verify.New(nil),
		Reports:  verify.Store{Root: filepath.Join(root, "reports")},
		Receipts: &service.Receipts{Root: filepath.Join(root, "receipts")},
	}
}
