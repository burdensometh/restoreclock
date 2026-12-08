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
	"restoreclock/scope"
	"restoreclock/source"
	"restoreclock/verify"
)

// ErrScopeMissing is returned when a scoped plan request names no closure.
var ErrScopeMissing = errors.New("scope_id is required for a scoped plan")

type Orchestrator struct {
	Registry *source.Store
	Evidence *evidence.Store
	Plans    planner.Store
	Planner  *planner.Builder
	Scopes   scope.Store
	Scoper   *scope.Builder
	Runs     *restore.Engine
	Reader   *readback.Reader
	Verifier *verify.Verifier
	Reports  verify.Store
	Receipts *Receipts
}

// CreateClosure freezes the recovery closure for the requested component set:
// upstream dependencies and whole barrier members are pulled in, retired
// components are returned as exclusions. The closure is persisted by identity,
// so repeated identical requests reuse one frozen answer.
func (o *Orchestrator) CreateClosure(requested []string) (scope.Closure, error) {
	reg, err := o.Registry.Load()
	if err != nil {
		return scope.Closure{}, err
	}
	c, err := o.Scoper.Compute(reg, requested)
	if err != nil {
		return scope.Closure{}, err
	}
	if err := o.Scopes.Put(c); err != nil {
		return scope.Closure{}, err
	}
	return c, nil
}

// GetClosure reloads a frozen closure against the current registry generation.
func (o *Orchestrator) GetClosure(id string) (scope.Closure, error) {
	reg, err := o.Registry.Load()
	if err != nil {
		return scope.Closure{}, err
	}
	return o.Scopes.Get(id, reg)
}

// CreatePlan keeps the whole-registry behaviour for callers that pass no
// scope. Scoped planning is the only path that may restore a strict subset:
// every member comes from the frozen closure, and the plan carries its
// identity so runs and verification cannot widen the set later.
func (o *Orchestrator) CreatePlan(scopeID string) (planner.Plan, error) {
	reg, err := o.Registry.Load()
	if err != nil {
		return planner.Plan{}, err
	}
	if scopeID == "" {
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
	sc, err := o.Scopes.Get(scopeID, reg)
	if err != nil {
		return planner.Plan{}, err
	}
	all, err := o.Evidence.LatestAll(sc.Components)
	if err != nil {
		return planner.Plan{}, err
	}
	p, err := o.Planner.BuildScoped(reg, sc, all)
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
