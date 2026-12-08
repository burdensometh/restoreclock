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
	if run.BaseRunID != "" {
		// The extension plan is fixed by run.PlanID; the base plan is read
		// from the base run's own journal entry.
		baseRun, err := o.Runs.Journal.Load(run.BaseRunID)
		if err != nil {
			return run, err
		}
		basePlan, err := o.Plans.Get(baseRun.PlanID)
		if err != nil {
			return run, err
		}
		return o.Runs.ResumeExtension(ctx, runID, basePlan, p)
	}
	return o.Runs.Resume(ctx, runID, p)
}

// ExtendRun advances a verified base run to the latest common cut using only
// continuous records after the base cut. The new plan is built and stored
// first; extension preflight runs inside the engine before any publication.
func (o *Orchestrator) ExtendRun(ctx context.Context, baseRunID, key string, request []byte) (restore.Run, error) {
	baseRunRecord, err := o.Runs.Journal.Load(baseRunID)
	if err != nil {
		return restore.Run{}, err
	}
	basePlan, err := o.Plans.Get(baseRunRecord.PlanID)
	if err != nil {
		return restore.Run{}, err
	}
	nextPlan, err := o.CreatePlan()
	if err != nil {
		return restore.Run{}, err
	}
	runID := extensionRunID(baseRunID, nextPlan.ID)
	receipt, reused, err := o.Receipts.LookupOrPut("extend:"+key, request, runID, time.Now().UTC())
	if err != nil {
		return restore.Run{}, err
	}
	if reused {
		if existing, loadErr := o.Runs.Journal.Load(receipt.ResourceID); loadErr == nil {
			return existing, nil
		}
	}
	return o.Runs.Extend(ctx, runID, basePlan, nextPlan, baseRunRecord)
}

// CompareRuns reads two published run directories independently and returns
// the semantic change set between them, for drill-to-drill review of how the
// later cut differs from the earlier safety cut.
func (o *Orchestrator) CompareRuns(baseRunID, laterRunID string) (readback.ChangeReport, error) {
	baseRun, err := o.Runs.Journal.Load(baseRunID)
	if err != nil {
		return readback.ChangeReport{}, err
	}
	laterRun, err := o.Runs.Journal.Load(laterRunID)
	if err != nil {
		return readback.ChangeReport{}, err
	}
	basePlan, err := o.Plans.Get(baseRun.PlanID)
	if err != nil {
		return readback.ChangeReport{}, err
	}
	laterPlan, err := o.Plans.Get(laterRun.PlanID)
	if err != nil {
		return readback.ChangeReport{}, err
	}
	baseView, err := o.Reader.Read(baseRun, basePlan)
	if err != nil {
		return readback.ChangeReport{}, err
	}
	laterView, err := o.Reader.Read(laterRun, laterPlan)
	if err != nil {
		return readback.ChangeReport{}, err
	}
	return readback.ChangeReport{
		BaseRunID:        baseRunID,
		BaseCut:          basePlan.Cut,
		LaterRunID:       laterRunID,
		LaterCut:         laterPlan.Cut,
		Differences:      readback.Compare(baseView, laterView),
		BaseMaxSequence:  baseView.MaxSequence,
		LaterMaxSequence: laterView.MaxSequence,
	}, nil
}

func extensionRunID(baseRunID, planID string) string {
	sum := sha256.Sum256([]byte("extend|" + baseRunID + "|" + planID))
	return hex.EncodeToString(sum[:16])
}

func (o *Orchestrator) VerifyRun(ctx context.Context, runID string) (verify.Report, error) {
	if err := ctx.Err(); err != nil {
		return verify.Report{}, err
	}
	run, err := o.Runs.Journal.Load(runID)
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
	report, err := o.Verifier.Verify(reg, p, run, view)
	if err != nil {
		return verify.Report{}, err
	}
	if err = o.Reports.Put(report); err != nil {
		return verify.Report{}, err
	}
	if report.Passed {
		if _, err = o.Runs.MarkVerified(runID, report.ID); err != nil {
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
