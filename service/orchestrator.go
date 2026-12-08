package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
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
		if run, loadErr := o.Runs.Journal.Load(runID); loadErr == nil {
			return run, nil
		}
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

func (o *Orchestrator) VerifyRun(ctx context.Context, runID string) (verify.Report, error) {
	if err := ctx.Err(); err != nil {
		return verify.Report{}, err
	}
	run, err := o.Runs.Journal.Load(runID)
	if err != nil {
		return verify.Report{}, err
	}
	// A verified run is terminal and its frozen measurements are authoritative.
	// Never re-time one: the stored report is the audit record.
	if run.Status == restore.Verified {
		if run.VerificationID == "" {
			return verify.Report{}, fmt.Errorf("verified run %s has no report identity", runID)
		}
		report, err := o.Reports.Get(runID, run.VerificationID)
		if err != nil {
			return verify.Report{}, fmt.Errorf("verified run %s report is unavailable: %w", runID, err)
		}
		return report, nil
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
	report, err := o.Verifier.Verify(reg, p, run, view)
	if err != nil {
		return verify.Report{}, err
	}
	if report.Passed {
		// Freeze the usable instant before recording that verification passed.
		// FreezeUsable computes the measured RUNNING total once; the report
		// quotes that frozen value from here on, so repeated queries cannot drift.
		_, nanos, err := o.Runs.FreezeUsable(runID)
		if err != nil {
			return verify.Report{}, err
		}
		report.UsableNanos = nanos
	}
	if err = o.Reports.Put(report); err != nil {
		return verify.Report{}, err
	}
	if report.Passed {
		if _, err = o.Runs.MarkVerified(runID, report.ID); err != nil {
			// A concurrent verification may have committed first. The frozen
			// usable instant is already authoritative, so return that stored
			// report rather than surface a conflict over report identity.
			if current, loadErr := o.Runs.Journal.Load(runID); loadErr == nil && current.Status == restore.Verified && current.VerificationID != "" {
				if stored, getErr := o.Reports.Get(runID, current.VerificationID); getErr == nil {
					return stored, nil
				}
			}
			return verify.Report{}, err
		}
	}
	return report, nil
}

func CanonicalRequest(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("canonical request: %w", err)
	}
	return b, nil
}
