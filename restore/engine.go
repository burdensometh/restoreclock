package restore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"restoreclock/evidence"
	"restoreclock/planner"
)

type Clock interface{ Now() time.Time }
type realClock struct{}

func (realClock) Now() time.Time { return time.Now().UTC() }

type Engine struct {
	Journal *Journal
	Faults  Injector
	Clock   Clock
}

// componentMaterializer emits the deterministic state stream for one
// component. A plain run materializes from the frozen snapshot and selected
// segments; an extension run materializes from the verified base output plus
// only the segments after the base cut.
type componentMaterializer func(selection evidence.Selection) ([]byte, int, error)

func New(j *Journal, faults Injector, clock Clock) *Engine {
	if faults == nil {
		faults = NoFaults{}
	}
	if clock == nil {
		clock = realClock{}
	}
	return &Engine{Journal: j, Faults: faults, Clock: clock}
}

func (e *Engine) Start(ctx context.Context, runID string, plan planner.Plan) (Run, error) {
	if runID == "" || plan.ID == "" {
		return Run{}, errors.New("run id and plan are required")
	}
	now := e.Clock.Now()
	run, err := e.Journal.Create(runID, plan.ID, now)
	if err != nil {
		return Run{}, err
	}
	return e.execute(ctx, run, plan, func(sel evidence.Selection) ([]byte, int, error) {
		return materialize(sel)
	})
}

func (e *Engine) Resume(ctx context.Context, runID string, plan planner.Plan) (Run, error) {
	run, err := e.Journal.Load(runID)
	if err != nil {
		return Run{}, err
	}
	if run.PlanID != plan.ID {
		return run, fmt.Errorf("run belongs to plan %s, not %s", run.PlanID, plan.ID)
	}
	if run.BaseRunID != "" {
		return run, errors.New("extension run must be resumed with ResumeExtension")
	}
	if run.Status == Verified {
		return run, nil
	}
	return e.execute(ctx, run, plan, func(sel evidence.Selection) ([]byte, int, error) {
		return materialize(sel)
	})
}

// Extend advances a previously verified base run to the later cut described by
// nextPlan. Every component consumes only the continuous log segments after
// the base cut. Preflight runs before the extension run is created, so a
// rejection (missing log, changed source or barriers, altered base output)
// leaves the base run and its output untouched.
func (e *Engine) Extend(ctx context.Context, runID string, basePlan, nextPlan planner.Plan, baseRunRecord Run) (Run, error) {
	if runID == "" || nextPlan.ID == "" {
		return Run{}, errors.New("run id and plan are required")
	}
	tails, err := ExtendPreflight(basePlan, nextPlan, baseRunRecord)
	if err != nil {
		return Run{}, err
	}
	run, err := e.Journal.CreateExtension(runID, nextPlan.ID, baseRunRecord.ID, e.Clock.Now())
	if err != nil {
		return Run{}, err
	}
	return e.execute(ctx, run, nextPlan, extensionMaterializer(baseRunRecord, basePlan, tails))
}

// ResumeExtension retries an extension run after a process loss. It re-runs
// preflight against the still-on-disk base output, so retrying can never
// publish against changed inputs; already committed components are skipped by
// execute, which keeps records from being replayed twice.
func (e *Engine) ResumeExtension(ctx context.Context, runID string, basePlan, nextPlan planner.Plan) (Run, error) {
	run, err := e.Journal.Load(runID)
	if err != nil {
		return Run{}, err
	}
	if run.BaseRunID == "" {
		return run, errors.New("run is not an extension run")
	}
	if run.PlanID != nextPlan.ID {
		return run, fmt.Errorf("run belongs to plan %s, not %s", run.PlanID, nextPlan.ID)
	}
	if run.Status == Verified {
		return run, nil
	}
	baseRunRecord, err := e.Journal.Load(run.BaseRunID)
	if err != nil {
		return Run{}, err
	}
	tails, err := ExtendPreflight(basePlan, nextPlan, baseRunRecord)
	if err != nil {
		return Run{}, err
	}
	return e.execute(ctx, run, nextPlan, extensionMaterializer(baseRunRecord, basePlan, tails))
}

func extensionMaterializer(baseRunRecord Run, basePlan planner.Plan, tails map[string][]evidence.Segment) componentMaterializer {
	return func(sel evidence.Selection) ([]byte, int, error) {
		baseSel, ok := basePlan.Selections[sel.ComponentID]
		if !ok {
			return nil, 0, fmt.Errorf("base plan lacks selection for %s", sel.ComponentID)
		}
		progress, ok := baseRunRecord.Progress[sel.ComponentID]
		if !ok {
			return nil, 0, fmt.Errorf("base run has no committed output for %s", sel.ComponentID)
		}
		basePath := filepath.Join(baseRunRecord.Root, "components", sel.ComponentID+".ndjson")
		return materializeExtension(basePath, progress.Digest, baseSel.LastSeq, tails[sel.ComponentID])
	}
}

func (e *Engine) execute(ctx context.Context, run Run, plan planner.Plan, materializeComponent componentMaterializer) (result Run, err error) {
	attemptStart := time.Now()
	run.Status = Running
	run.Failure = ""
	run.UpdatedAt = e.Clock.Now()
	if err = e.Journal.Update(run); err != nil {
		return run, err
	}
	defer func() {
		run.ElapsedNanos += time.Since(attemptStart).Nanoseconds()
		run.UpdatedAt = e.Clock.Now()
		if err != nil {
			run.Status = Failed
			run.Failure = err.Error()
		}
		if saveErr := e.Journal.Update(run); err == nil && saveErr != nil {
			err = saveErr
		}
		result = run
	}()
	for _, component := range plan.Order {
		if err = ctx.Err(); err != nil {
			return run, err
		}
		selection, ok := plan.Selections[component]
		if !ok {
			return run, fmt.Errorf("plan lacks selection for %s", component)
		}
		if progress, done := run.Progress[component]; done {
			path := filepath.Join(run.Root, "components", component+".ndjson")
			b, readErr := os.ReadFile(path)
			if readErr != nil {
				return run, fmt.Errorf("committed component %s missing: %w", component, readErr)
			}
			s := sha256.Sum256(b)
			if hex.EncodeToString(s[:]) != progress.Digest {
				return run, fmt.Errorf("committed component %s changed", component)
			}
			continue
		}
		if err = e.Faults.Check(ctx, BeforeComponent, component); err != nil {
			return run, err
		}
		var data []byte
		var rows int
		data, rows, err = materializeComponent(selection)
		if err != nil {
			return run, fmt.Errorf("replay %s: %w", component, err)
		}
		dir := filepath.Join(run.Root, "components")
		if err = os.MkdirAll(dir, 0o755); err != nil {
			return run, err
		}
		tmp, createErr := os.CreateTemp(dir, "."+component+"-*")
		if createErr != nil {
			return run, createErr
		}
		tmpName := tmp.Name()
		cleanup := func() { tmp.Close(); os.Remove(tmpName) }
		if _, err = tmp.Write(data); err != nil {
			cleanup()
			return run, err
		}
		if err = tmp.Sync(); err != nil {
			cleanup()
			return run, err
		}
		if err = tmp.Close(); err != nil {
			os.Remove(tmpName)
			return run, err
		}
		if err = e.Faults.Check(ctx, AfterTempWrite, component); err != nil {
			os.Remove(tmpName)
			return run, err
		}
		final := filepath.Join(dir, component+".ndjson")
		if old, readErr := os.ReadFile(final); readErr == nil {
			oldSum, newSum := sha256.Sum256(old), sha256.Sum256(data)
			if oldSum != newSum {
				os.Remove(tmpName)
				return run, fmt.Errorf("uncommitted published bytes for %s conflict with replay", component)
			}
			os.Remove(tmpName)
		} else if !os.IsNotExist(readErr) {
			os.Remove(tmpName)
			return run, readErr
		} else if err = os.Rename(tmpName, final); err != nil {
			os.Remove(tmpName)
			return run, err
		}
		if err = e.Faults.Check(ctx, AfterPublish, component); err != nil {
			return run, err
		}
		if err = e.Faults.Check(ctx, BeforeProgress, component); err != nil {
			return run, err
		}
		sum := sha256.Sum256(data)
		run.Progress[component] = ComponentProgress{ComponentID: component, PlanID: plan.ID, Digest: hex.EncodeToString(sum[:]), Rows: rows, Bytes: int64(len(data)), CommittedAt: e.Clock.Now()}
		run.UpdatedAt = e.Clock.Now()
		if err = e.Journal.Update(run); err != nil {
			return run, err
		}
	}
	run.Status = Restored
	run.UsableAt = e.Clock.Now()
	run.UpdatedAt = run.UsableAt
	return run, nil
}

func (e *Engine) MarkVerified(runID, verificationID string) (Run, error) {
	run, err := e.Journal.Load(runID)
	if err != nil {
		return Run{}, err
	}
	if run.Status != Restored && run.Status != Verified {
		return run, fmt.Errorf("run status %s cannot be verified", run.Status)
	}
	if run.VerificationID != "" && run.VerificationID != verificationID {
		return run, errors.New("verification identity cannot change")
	}
	run.Status = Verified
	run.VerificationID = verificationID
	run.UpdatedAt = e.Clock.Now()
	return run, e.Journal.Update(run)
}
