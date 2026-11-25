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
	return e.execute(ctx, run, plan)
}

func (e *Engine) Resume(ctx context.Context, runID string, plan planner.Plan) (Run, error) {
	run, err := e.Journal.Load(runID)
	if err != nil {
		return Run{}, err
	}
	if run.PlanID != plan.ID {
		return run, fmt.Errorf("run belongs to plan %s, not %s", run.PlanID, plan.ID)
	}
	if run.Status == Verified {
		return run, nil
	}
	return e.execute(ctx, run, plan)
}

func (e *Engine) execute(ctx context.Context, run Run, plan planner.Plan) (result Run, err error) {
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
		data, rows, err = materialize(selection)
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
