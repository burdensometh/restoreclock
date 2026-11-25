package planner

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

type Store struct{ Root string }

func (s Store) Put(plan Plan) error {
	id, err := plan.CanonicalID()
	if err != nil {
		return err
	}
	if id != plan.ID {
		return fmt.Errorf("plan identity mismatch: expected %s got %s", id, plan.ID)
	}
	b, err := json.MarshalIndent(plan, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(s.Root, 0o755); err != nil {
		return err
	}
	path := filepath.Join(s.Root, plan.ID+".json")
	if old, err := os.ReadFile(path); err == nil {
		var existing Plan
		if json.Unmarshal(old, &existing) == nil && existing.ID == plan.ID {
			return nil
		}
		return fmt.Errorf("plan path collision for %s", plan.ID)
	}
	tmp, err := os.CreateTemp(s.Root, ".plan-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	if _, err := tmp.Write(append(b, '\n')); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(name, path)
}

func (s Store) Get(id string) (Plan, error) {
	b, err := os.ReadFile(filepath.Join(s.Root, id+".json"))
	if err != nil {
		return Plan{}, err
	}
	var p Plan
	if err := json.Unmarshal(b, &p); err != nil {
		return Plan{}, err
	}
	actual, err := p.CanonicalID()
	if err != nil {
		return Plan{}, err
	}
	if p.ID != id || actual != id {
		return Plan{}, fmt.Errorf("stored plan identity invalid")
	}
	return p, nil
}
