package restore

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

type Journal struct {
	root string
	mu   sync.Mutex
}

func NewJournal(root string) *Journal { return &Journal{root: root} }

func (j *Journal) Create(runID, planID string, now time.Time) (Run, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	path := j.path(runID)
	if _, err := os.Stat(path); err == nil {
		return Run{}, fmt.Errorf("run %s already exists", runID)
	}
	r := Run{ID: runID, PlanID: planID, Root: filepath.Join(j.root, runID), Status: Pending, StartedAt: now, UpdatedAt: now, Progress: map[string]ComponentProgress{}, Verification: Verification{State: VerificationUnverified}}
	return r, j.saveUnlocked(r)
}

// List returns the IDs of all runs whose journal directory contains run.json,
// sorted for deterministic startup recovery sweeps.
func (j *Journal) List() ([]string, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	entries, err := os.ReadDir(j.root)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	ids := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		if _, err := os.Stat(filepath.Join(j.root, entry.Name(), "run.json")); err == nil {
			ids = append(ids, entry.Name())
		}
	}
	sort.Strings(ids)
	return ids, nil
}

func (j *Journal) Load(runID string) (Run, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.loadUnlocked(runID)
}

func (j *Journal) Update(run Run) error {
	j.mu.Lock()
	defer j.mu.Unlock()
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
	return j.saveUnlocked(run)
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
	// Runs written before the verification contract existed have no
	// verification block; expose the explicit never-verified state.
	if r.Verification.State == "" {
		r.Verification.State = VerificationUnverified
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
