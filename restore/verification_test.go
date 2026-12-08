package restore_test

import (
	"context"
	"testing"
	"time"

	"restoreclock/planner"
	"restoreclock/restore"
)

type manualClock struct{ t time.Time }

func (c *manualClock) Now() time.Time {
	c.t = c.t.Add(time.Second)
	return c.t
}

func newContractEngine(t *testing.T) (*restore.Engine, *restore.Journal, *manualClock) {
	t.Helper()
	clock := &manualClock{t: time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)}
	journal := restore.NewJournal(t.TempDir())
	engine := restore.New(journal, nil, clock)
	if _, err := journal.Create("run-state", "plan-1", clock.Now()); err != nil {
		t.Fatal(err)
	}
	run, err := journal.Load("run-state")
	if err != nil {
		t.Fatal(err)
	}
	run.Status = restore.Restored
	if err := journal.Update(run); err != nil {
		t.Fatal(err)
	}
	return engine, journal, clock
}

func TestApplyVerificationReadyTransitionsAndInvariant(t *testing.T) {
	engine, journal, clock := newContractEngine(t)

	failed := restore.Verification{
		State: restore.VerificationFailed, Passed: false, Ready: false,
		AttemptCount: 1, LatestAttemptID: "att-000001", LatestReportID: "rep-fail",
		VerifiedAt: clock.Now(),
	}
	run, err := engine.ApplyVerification("run-state", failed)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != restore.Restored {
		t.Fatalf("failed conclusion moved status to %s; must stay RESTORED", run.Status)
	}
	if run.Verification.State != restore.VerificationFailed || run.Verification.Ready {
		t.Fatalf("failed projection=%+v", run.Verification)
	}
	if run.Usable() {
		t.Fatal("failed conclusion must never be usable/READY")
	}
	if run.VerificationID != "rep-fail" {
		t.Fatalf("legacy pointer=%q", run.VerificationID)
	}
	updatedAfterFail := run.UpdatedAt

	// Re-applying the same projection is a no-op: UpdatedAt must not move.
	run2, err := engine.ApplyVerification("run-state", failed)
	if err != nil {
		t.Fatal(err)
	}
	if !run2.UpdatedAt.Equal(updatedAfterFail) {
		t.Fatalf("idempotent apply bumped UpdatedAt: %s -> %s", updatedAfterFail, run2.UpdatedAt)
	}

	// A later passing conclusion projects READY.
	passed := restore.Verification{
		State: restore.VerificationPassed, Passed: true, Ready: true,
		AttemptCount: 2, LatestAttemptID: "att-000002", LatestReportID: "rep-pass",
		VerifiedAt: clock.Now(),
	}
	run, err = engine.ApplyVerification("run-state", passed)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != restore.Ready || !run.Usable() {
		t.Fatalf("passing conclusion status=%s usable=%v", run.Status, run.Usable())
	}
	if run.Verification.State != restore.VerificationPassed || !run.Verification.Ready {
		t.Fatalf("passed projection=%+v", run.Verification)
	}
	if run.VerificationID != "rep-pass" {
		t.Fatalf("legacy pointer should track latest report, got %q", run.VerificationID)
	}

	// A subsequent failed re-verification must withdraw READY (the old pass
	// report stays on disk in the verify store; here the contract flips).
	run, err = engine.ApplyVerification("run-state", restore.Verification{
		State: restore.VerificationFailed, AttemptCount: 3,
		LatestAttemptID: "att-000003", LatestReportID: "rep-fail-2", VerifiedAt: clock.Now(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != restore.Restored || run.Usable() {
		t.Fatalf("later failure must withdraw READY: status=%s usable=%v", run.Status, run.Usable())
	}
	if run.Verification.Ready || run.Verification.State != restore.VerificationFailed {
		t.Fatalf("projection after later failure=%+v", run.Verification)
	}

	// The durable journal reflects the final contract after reload.
	reloaded, err := journal.Load("run-state")
	if err != nil {
		t.Fatal(err)
	}
	if reloaded.Status != restore.Restored || reloaded.Verification.State != restore.VerificationFailed || reloaded.Verification.AttemptCount != 3 {
		t.Fatalf("durable contract mismatch: %+v", reloaded)
	}
}

func TestApplyVerificationDoesNotPromoteIncompleteRestore(t *testing.T) {
	clock := &manualClock{t: time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)}
	journal := restore.NewJournal(t.TempDir())
	engine := restore.New(journal, nil, clock)
	if _, err := journal.Create("run-running", "plan-1", clock.Now()); err != nil {
		t.Fatal(err)
	}
	run, err := journal.Load("run-running")
	if err != nil {
		t.Fatal(err)
	}
	run.Status = restore.Running
	if err := journal.Update(run); err != nil {
		t.Fatal(err)
	}
	// Even a passing projection must not rewrite the restore lifecycle while
	// the restore itself has not completed.
	got, err := engine.ApplyVerification("run-running", restore.Verification{
		State: restore.VerificationPassed, AttemptCount: 1, LatestReportID: "r",
		VerifiedAt: clock.Now(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != restore.Running {
		t.Fatalf("incomplete restore status changed to %s", got.Status)
	}
	if got.Verification.State != restore.VerificationPassed || !got.Verification.Ready {
		t.Fatalf("verification block should still project: %+v", got.Verification)
	}
}

func TestResumeIsNoopForReadyRun(t *testing.T) {
	clock := &manualClock{t: time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)}
	journal := restore.NewJournal(t.TempDir())
	engine := restore.New(journal, nil, clock)
	created, err := journal.Create("run-ready", "plan-1", clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	created.Status = restore.Ready
	created.Verification = restore.Verification{State: restore.VerificationPassed, Ready: true}
	if err := journal.Update(created); err != nil {
		t.Fatal(err)
	}
	plan := planner.Plan{ID: "plan-1"}
	got, err := engine.Resume(context.Background(), "run-ready", plan)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != restore.Ready {
		t.Fatalf("Resume on READY run must be a no-op, got %s", got.Status)
	}
}
