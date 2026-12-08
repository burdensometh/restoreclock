package restore

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type Journal struct {
	root string
	mu   sync.Mutex
}

func NewJournal(root string) *Journal { return &Journal{root: root} }

// lock serializes each run's read-modify-write cycle within one process. Cross
// process exclusion is provided by an O_EXCL lock file; see lock.go.
type RunLock func(runID string) (release func(), err error)

func (j *Journal) Create(runID, planID string, now time.Time) (Run, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	path := j.path(runID)
	if _, err := os.Stat(path); err == nil {
		return Run{}, fmt.Errorf("run %s already exists", runID)
	}
	r := Run{ID: runID, PlanID: planID, Root: filepath.Join(j.root, runID), Status: Pending, StartedAt: now, UpdatedAt: now, Progress: map[string]ComponentProgress{}}
	return r, j.saveUnlocked(r)
}

func (j *Journal) Load(runID string) (Run, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.loadUnlocked(runID)
}

func (j *Journal) Update(run Run) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.updateUnlocked(run)
}

func (j *Journal) updateUnlocked(run Run) error {
	current, err := j.loadUnlocked(run.ID)
	if err != nil {
		return err
	}
	if current.PlanID != run.PlanID {
		return errors.New("run plan identity cannot change")
	}
	for id, p := range current.Progress {
		if next, ok := run.Progress[id]; !ok || next.Digest != p.Digest {
			return fmt.Errorf("committed progress for %s cannot change", id)
		}
	}
	// A verified run is terminal: its frozen usable instant and identity survive
	// every later write.
	if current.Status == Verified && run.Status != Verified {
		return errors.New("verified run status cannot change")
	}
	if !current.UsableAt.IsZero() {
		if !run.UsableAt.Equal(current.UsableAt) {
			return errors.New("frozen usable instant cannot change")
		}
		if run.UsableNanos != current.UsableNanos {
			return errors.New("frozen measured time cannot change")
		}
	}
	if current.ClockEpoch == run.ClockEpoch && run.ClockFloor < current.ClockFloor {
		return fmt.Errorf("clock floor %d cannot move below committed %d", run.ClockFloor, current.ClockFloor)
	}
	// The attempt ledger is append-only. A writer may extend it but never
	// rewrite, truncate or edit already recorded attempts.
	if err := checkAttemptsAppended(current, run); err != nil {
		return err
	}
	if err := run.Reconcile(); err != nil {
		return err
	}
	return j.saveUnlocked(run)
}

func checkAttemptsAppended(current, next Run) error {
	if len(next.Attempts) < len(current.Attempts) {
		return errors.New("attempt history cannot be truncated")
	}
	if len(current.Attempts) == 0 {
		return nil
	}
	// Everything before the final currently-recorded attempt is immutable.
	last := len(current.Attempts) - 1
	for i := 0; i < last; i++ {
		if next.Attempts[i] != current.Attempts[i] {
			return fmt.Errorf("attempt %d cannot be rewritten", current.Attempts[i].Seq)
		}
	}
	if err := checkAttemptClose(current.Attempts[last], next.Attempts[last]); err != nil {
		return err
	}
	return nil
}

// checkAttemptClose permits exactly one transition of the newest attempt from
// open to closed. An attempt that is already closed can never change again, so
// a restart cannot recompute an old interval.
func checkAttemptClose(cur, next Attempt) error {
	if cur == next {
		return nil
	}
	if !cur.Open() {
		return fmt.Errorf("attempt %d is closed and cannot be rewritten", cur.Seq)
	}
	if next.Open() || next.Seq != cur.Seq || next.StartNanos != cur.StartNanos || next.StartedAt != cur.StartedAt || next.Epoch != cur.Epoch {
		return fmt.Errorf("attempt %d may only be closed, not rewritten", cur.Seq)
	}
	if next.EndNanos < next.StartNanos {
		return fmt.Errorf("attempt %d ends before it starts", cur.Seq)
	}
	return nil
}

func (j *Journal) path(id string) string { return filepath.Join(j.root, id, "run.json") }

func (j *Journal) loadUnlocked(id string) (Run, error) {
	b, err := os.ReadFile(j.path(id))
	if err != nil {
		return Run{}, err
	}
	var r Run
	if err := json.Unmarshal(b, &r); err != nil {
		return Run{}, err
	}
	if r.Progress == nil {
		r.Progress = map[string]ComponentProgress{}
	}
	return r, nil
}

func (j *Journal) saveUnlocked(r Run) error {
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	path := j.path(r.ID)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".run-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if _, err = f.Write(append(b, '\n')); err != nil {
		f.Close()
		return err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(name, path)
}
