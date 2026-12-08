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

// MonoSource supplies attempt markers: readings from a host-wide monotonic
// clock. Within one epoch the readings never decrease, including across process
// restarts. The default is the host's CLOCK_MONOTONIC. Tests inject a frozen or
// regressing source to exercise the guards.
type MonoSource interface {
	Monotonic() time.Duration
	// Epoch identifies the boot the readings belong to.
	Epoch() string
}

type hostMono struct{}

func (hostMono) Monotonic() time.Duration { return monotonicNow() }
func (hostMono) Epoch() string            { return monotonicEpoch() }

// HostMono is the production marker source. Unlike time.Since(processStart) it
// does not reset when a new process begins, so a resumed attempt is ordered
// above every interval the previous process committed in the same epoch.
func HostMono() MonoSource { return hostMono{} }

type Engine struct {
	Journal *Journal
	Faults  Injector
	Clock   Clock
	// Monotonic supplies attempt markers. Empty values default to HostMono().
	Mono MonoSource
}

func New(j *Journal, faults Injector, clock Clock) *Engine {
	if faults == nil {
		faults = NoFaults{}
	}
	if clock == nil {
		clock = realClock{}
	}
	return &Engine{Journal: j, Faults: faults, Clock: clock, Mono: HostMono()}
}

func (e *Engine) marker() (string, int64) { return e.Mono.Epoch(), int64(e.Mono.Monotonic()) }

// Start opens the first attempt. It holds the run's attempt lock for the whole
// execution so a concurrent Start/Resume of the same run is refused rather than
// racing this attempt into the journal.
func (e *Engine) Start(ctx context.Context, runID string, plan planner.Plan) (Run, error) {
	if runID == "" || plan.ID == "" {
		return Run{}, errors.New("run id and plan are required")
	}
	release, err := e.Journal.lockRun(runID)
	if err != nil {
		return Run{}, err
	}
	defer release()
	now := e.Clock.Now()
	run, err := e.Journal.Create(runID, plan.ID, now)
	if err != nil {
		return Run{}, err
	}
	return e.execute(ctx, run, plan)
}

func (e *Engine) Resume(ctx context.Context, runID string, plan planner.Plan) (Run, error) {
	release, err := e.Journal.lockRun(runID)
	if err != nil {
		return Run{}, err
	}
	defer release()
	run, err := e.Journal.Load(runID)
	if err != nil {
		return Run{}, err
	}
	if run.PlanID != plan.ID {
		return run, fmt.Errorf("run belongs to plan %s, not %s", run.PlanID, plan.ID)
	}
	if run.Status == Verified {
		// A verified run is terminal: its usable instant was frozen when
		// verification passed and must not be recomputed by a resume.
		return run, nil
	}
	return e.execute(ctx, run, plan)
}

func (e *Engine) execute(ctx context.Context, run Run, plan planner.Plan) (result Run, err error) {
	// Reconcile first: the loaded ledger must already be self-consistent. If a
	// previous attempt died mid-flight, close its open interval now with the
	// latest committed marker (never a recomputed or older one) so the wait
	// between processes stays outside RUNNING time.
	if recErr := run.Reconcile(); recErr != nil {
		return run, recErr
	}
	// Close any interval the previous process left open before deciding that
	// the clock is sane: the close uses only data already committed to disk.
	// The closed ledger (with RunNanos re-derived) is persisted with the new
	// attempt below, so the recovery is durable before any new work starts.
	if run.closeAbandoned() {
		if err = e.Journal.Update(run); err != nil {
			return run, err
		}
	}
	epoch, start := e.marker()
	if epoch == run.ClockEpoch && start < run.ClockFloor {
		// Same boot, yet the clock reads below what was already committed:
		// refusing is the only way to avoid a negative or replayed interval.
		return run, fmt.Errorf("%w: marker %d below floor %d", ErrClockRegression, start, run.ClockFloor)
	}
	// A new epoch means the host rebooted and its monotonic clock restarted.
	// Markers from the previous epoch are kept as history but are never
	// compared with new ones, so the unused old floor is replaced rather than
	// subtracted.
	run.ClockEpoch = epoch
	run.ClockFloor = start
	run.AttemptCounter++
	attempt := Attempt{Seq: run.AttemptCounter, Epoch: epoch, StartNanos: start, StartedAt: e.Clock.Now()}
	run.Attempts = append(run.Attempts, attempt)
	run.Status = Running
	run.Failure = ""
	run.UpdatedAt = attempt.StartedAt
	if err = e.Journal.Update(run); err != nil {
		return run, err
	}
	defer func() {
		attempt = run.Attempts[len(run.Attempts)-1]
		if attempt.Open() {
			epochNow, end := e.marker()
			if epochNow == attempt.Epoch && end < attempt.StartNanos {
				// The marker regressed inside one epoch, which a conforming
				// monotonic clock never does. Clamping keeps the stored span
				// non-negative; the floor guard still refuses to start a
				// later attempt from an untrustworthy clock.
				end = attempt.StartNanos
			}
			if epochNow != attempt.Epoch {
				// A reboot happened mid-attempt. The old epoch's markers end
				// here; the new epoch's can never be subtracted.
				end = attempt.StartNanos
			}
			attempt.EndNanos = end
			attempt.EndedAt = e.Clock.Now()
			run.Attempts[len(run.Attempts)-1] = attempt
			run.RunNanos = sumClosed(run.Attempts)
			if epochNow == attempt.Epoch && end > run.ClockFloor {
				run.ClockFloor = end
			}
		}
		run.ElapsedNanos = run.RunNanos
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
		// Record the marker of this durable commit. If the process dies before
		// the attempt closes, the next process ends the interval at this last
		// committed marker instead of a fresh reading or a recomputation.
		if epochNow, m := e.marker(); epochNow == run.ClockEpoch && m > run.ClockFloor {
			run.ClockFloor = m
		}
		run.UpdatedAt = e.Clock.Now()
		if err = e.Journal.Update(run); err != nil {
			return run, err
		}
	}
	run.Status = Restored
	if epochNow, m := e.marker(); epochNow == run.ClockEpoch && m > run.ClockFloor {
		run.ClockFloor = m
	}
	run.UpdatedAt = e.Clock.Now()
	return run, nil
}

// MarkVerified records that verification passed and moves the run to its
// terminal state. FreezeUsable must run before this so the measured time that
// the report quotes is fixed exactly once; a later resume of a verified run
// returns the frozen values untouched.
func (e *Engine) MarkVerified(runID, verificationID string) (Run, error) {
	release, err := e.Journal.lockRun(runID)
	if err != nil {
		return Run{}, err
	}
	defer release()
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

// FreezeUsable computes the usable instant exactly once, after verification has
// passed, and returns the frozen value. Repeated calls return the stored value
// so that queries cannot drift with later clock readings. The measured duration
// is the sum of RUNNING attempt spans, re-derived from the attempt ledger rather
// than trusted from a stored aggregate.
func (e *Engine) FreezeUsable(runID string) (time.Time, int64, error) {
	run, err := e.Journal.Load(runID)
	if err != nil {
		return time.Time{}, 0, err
	}
	if !run.UsableAt.IsZero() {
		return run.UsableAt, run.UsableNanos, nil
	}
	if run.Status != Restored && run.Status != Verified {
		return time.Time{}, 0, fmt.Errorf("run status %s has no usable instant", run.Status)
	}
	release, err := e.Journal.lockRun(runID)
	if err != nil {
		return time.Time{}, 0, err
	}
	defer release()
	// Re-read under the lock: a concurrent freeze may have won.
	run, err = e.Journal.Load(runID)
	if err != nil {
		return time.Time{}, 0, err
	}
	if !run.UsableAt.IsZero() {
		return run.UsableAt, run.UsableNanos, nil
	}
	if err := run.Reconcile(); err != nil {
		return time.Time{}, 0, err
	}
	run.UsableNanos = run.RunNanos
	run.ElapsedNanos = run.RunNanos
	run.UsableAt = e.Clock.Now()
	run.UpdatedAt = run.UsableAt
	if err := e.Journal.Update(run); err != nil {
		return time.Time{}, 0, err
	}
	return run.UsableAt, run.UsableNanos, nil
}
