package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"restoreclock/evidence"
	"restoreclock/planner"
	"restoreclock/readback"
	"restoreclock/restore"
	"restoreclock/source"
	"restoreclock/verify"
)

type Orchestrator struct {
	Registry *source.Store
	Evidence *evidence.Store
	Plans    planner.Store
	Planner  *planner.Builder
	Runs     *restore.Engine
	Reader   *readback.Reader
	Verifier *verify.Verifier
	Reports  verify.Store
	Receipts *Receipts
}

func (o *Orchestrator) CreatePlan() (planner.Plan, error) {
	reg, err := o.Registry.Load()
	if err != nil {
		return planner.Plan{}, err
	}
	all, err := o.Evidence.LatestAll(reg.ActiveIDs())
	if err != nil {
		return planner.Plan{}, err
	}
	p, err := o.Planner.Build(reg, all)
	if err != nil {
		return planner.Plan{}, err
	}
	if err = o.Plans.Put(p); err != nil {
		return planner.Plan{}, err
	}
	return p, nil
}

func (o *Orchestrator) StartRun(ctx context.Context, planID, key string, request []byte) (restore.Run, error) {
	p, err := o.Plans.Get(planID)
	if err != nil {
		return restore.Run{}, err
	}
	sum := sha256.Sum256(append([]byte(planID+"|"), request...))
	runID := hex.EncodeToString(sum[:16])
	receipt, reused, err := o.Receipts.LookupOrPut("run:"+key, request, runID, time.Now().UTC())
	if err != nil {
		return restore.Run{}, err
	}
	if reused {
		runID = receipt.ResourceID
		return o.GetRun(ctx, runID)
	}
	return o.Runs.Start(ctx, runID, p)
}

func (o *Orchestrator) ResumeRun(ctx context.Context, runID string) (restore.Run, error) {
	run, err := o.Runs.Journal.Load(runID)
	if err != nil {
		return restore.Run{}, err
	}
	p, err := o.Plans.Get(run.PlanID)
	if err != nil {
		return run, err
	}
	return o.Runs.Resume(ctx, runID, p)
}

// VerifyContractView is the state contract served by
// GET /v1/runs/{id}/verify: the projected run contract plus the full
// append-only attempt history and the latest immutable report.
type VerifyContractView struct {
	Run     restore.Run               `json:"run"`
	State   restore.VerificationState `json:"state"`
	Ready   bool                      `json:"ready"`
	History verify.History            `json:"history"`
	Latest  *verify.Attempt           `json:"latest,omitempty"`
	Report  *verify.Report            `json:"report,omitempty"`
}

// VerifyRun evaluates the run's independent readback view and records one
// verification attempt. The state contract is advanced from the latest
// conclusion: a passing conclusion projects the run to READY; a failing
// conclusion leaves it at RESTORED with verification.state=FAILED and never
// READY. Old reports and attempts are never modified.
//
// Repeating verification against the same read view reuses the conclusion
// already recorded for that view: the same immutable report ID is returned
// and no duplicate attempt is appended.
//
// Before evaluating, the run is reconciled against durable reports and the
// attempt ledger, so a process that died between report publication and
// state advancement is recovered deterministically.
func (o *Orchestrator) VerifyRun(ctx context.Context, runID string) (verify.Report, error) {
	if err := ctx.Err(); err != nil {
		return verify.Report{}, err
	}
	run, err := o.RecoverRun(ctx, runID)
	if err != nil {
		return verify.Report{}, err
	}
	p, err := o.Plans.Get(run.PlanID)
	if err != nil {
		return verify.Report{}, err
	}
	reg, err := o.Registry.Load()
	if err != nil {
		return verify.Report{}, err
	}
	view, err := o.Reader.Read(run, p)
	if err != nil {
		return verify.Report{}, err
	}
	viewDigest := verify.FingerprintView(view)

	// Same view already concluded: reuse the immutable report and its
	// attempt instead of evaluating and minting a duplicate conclusion.
	if prior, ok, err := o.Reports.FindAttemptByView(runID, viewDigest); err != nil {
		return verify.Report{}, err
	} else if ok {
		return o.Reports.LoadReport(runID, prior.ReportID)
	}

	report, err := o.Verifier.Verify(reg, p, run, view)
	if err != nil {
		return verify.Report{}, err
	}
	if report.ViewDigest == "" {
		report.ViewDigest = viewDigest
	}
	// Publication order matters for crash recovery: the immutable report is
	// durable first, then the append-only attempt index, then the run
	// projection. Every intermediate window is reconciled by RecoverRun.
	if err = o.Reports.Put(report); err != nil {
		return verify.Report{}, err
	}
	attempt := verify.Attempt{
		RunID:        runID,
		PlanID:       p.ID,
		ReportID:     report.ID,
		ViewDigest:   report.ViewDigest,
		Conclusion:   verify.ConclusionFor(report.Passed),
		Passed:       report.Passed,
		FailedChecks: verify.FailedCheckCodes(report),
		CreatedAt:    report.VerifiedAt,
	}
	history, err := o.Reports.AppendAttempt(attempt)
	if err != nil {
		return verify.Report{}, err
	}
	latest, ok := history.Latest()
	if !ok {
		return verify.Report{}, fmt.Errorf("attempt ledger for run %s is empty after append", runID)
	}
	if _, err = o.Runs.ApplyVerification(runID, projectionFromAttempt(latest, len(history.Attempts))); err != nil {
		return verify.Report{}, err
	}
	return report, nil
}

// VerifyContract returns the full verification state contract for a run,
// reconciling any interrupted publication first.
func (o *Orchestrator) VerifyContract(ctx context.Context, runID string) (VerifyContractView, error) {
	run, err := o.RecoverRun(ctx, runID)
	if err != nil {
		return VerifyContractView{}, err
	}
	history, err := o.Reports.LoadHistory(runID)
	if err != nil {
		return VerifyContractView{}, err
	}
	out := VerifyContractView{
		Run:     run,
		State:   run.Verification.State,
		Ready:   run.Verification.Ready,
		History: history,
	}
	if latest, ok := history.Latest(); ok {
		attempt := latest
		out.Latest = &attempt
		report, err := o.Reports.LoadReport(runID, latest.ReportID)
		if err != nil {
			return VerifyContractView{}, err
		}
		out.Report = &report
	}
	return out, nil
}

// GetRun returns the run state contract after deterministic reconciliation of
// its verification artifacts. It is the read path used by the API so a
// recovered process exposes the correct three-way verification state even
// before a new verify request arrives.
func (o *Orchestrator) GetRun(ctx context.Context, runID string) (restore.Run, error) {
	return o.RecoverRun(ctx, runID)
}

// ListRuns returns all known runs sorted by ID without reconciliation.
func (o *Orchestrator) ListRuns() ([]restore.Run, error) {
	ids, err := o.Runs.Journal.List()
	if err != nil {
		return nil, err
	}
	runs := make([]restore.Run, 0, len(ids))
	for _, id := range ids {
		run, err := o.Runs.Journal.Load(id)
		if err != nil {
			return nil, err
		}
		runs = append(runs, run)
	}
	return runs, nil
}

// RecoverRun deterministically reconciles one run's verification artifacts
// and projects the latest conclusion onto its journal record.
//
// The durable truth is the set of immutable report files plus the append-only
// attempt ledger. Reports missing from the ledger are backfilled in a stable
// order; the latest ledger entry then defines the run's verification block
// and lifecycle status. The result is a pure function of the durable files,
// so repeating recovery after a crash converges to the same contract.
func (o *Orchestrator) RecoverRun(ctx context.Context, runID string) (restore.Run, error) {
	if err := ctx.Err(); err != nil {
		return restore.Run{}, err
	}
	history, err := o.Reports.ReconcileRun(runID)
	if err != nil {
		return restore.Run{}, err
	}
	run, err := o.Runs.Journal.Load(runID)
	if err != nil {
		return restore.Run{}, err
	}
	if latest, ok := history.Latest(); ok {
		return o.Runs.ApplyVerification(runID, projectionFromAttempt(latest, len(history.Attempts)))
	}
	// No verification artifacts: expose the explicit never-verified state,
	// preserving any legacy VERIFIED pointer as an in-memory projection.
	run.Verification = legacyVerification(run)
	return run, nil
}

// RecoverAll reconciles every run in the journal. It is intended for process
// startup. Recovery errors for individual runs are joined and returned while
// other runs are still recovered.
func (o *Orchestrator) RecoverAll(ctx context.Context) ([]restore.Run, error) {
	ids, err := o.Runs.Journal.List()
	if err != nil {
		return nil, err
	}
	runs := make([]restore.Run, 0, len(ids))
	var recoveryErrs []error
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return runs, err
		}
		run, err := o.RecoverRun(ctx, id)
		if err != nil {
			recoveryErrs = append(recoveryErrs, fmt.Errorf("recover run %s: %w", id, err))
			continue
		}
		runs = append(runs, run)
	}
	return runs, errors.Join(recoveryErrs...)
}

func projectionFromAttempt(a verify.Attempt, count int) restore.Verification {
	state := restore.VerificationUnverified
	if a.Passed || a.Conclusion == verify.ConclusionPassed {
		state = restore.VerificationPassed
	} else if a.Conclusion == verify.ConclusionFailed || !a.Passed {
		state = restore.VerificationFailed
	}
	return restore.Verification{
		State:           state,
		Ready:           state == restore.VerificationPassed,
		AttemptCount:    count,
		LatestAttemptID: a.ID,
		LatestReportID:  a.ReportID,
		ViewDigest:      a.ViewDigest,
		Passed:          state == restore.VerificationPassed,
		VerifiedAt:      a.CreatedAt,
	}
}

// legacyVerification projects a run.json written before the verification
// contract existed. A non-empty legacy VerificationID means a passing
// verification had been recorded and the run had been advanced to VERIFIED.
func legacyVerification(r restore.Run) restore.Verification {
	if r.Verification.State != "" {
		return r.Verification
	}
	if r.VerificationID != "" {
		return restore.Verification{
			State:          restore.VerificationPassed,
			Ready:          true,
			Passed:         true,
			AttemptCount:   1,
			LatestReportID: r.VerificationID,
			VerifiedAt:     r.UpdatedAt,
		}
	}
	return restore.Verification{State: restore.VerificationUnverified}
}

func CanonicalRequest(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("canonical request: %w", err)
	}
	return b, nil
}
