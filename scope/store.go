package scope

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"restoreclock/source"
)

// Store persists frozen closures by their content-addressed identity. A Put
// with the same identity is a no-op, so retried requests never mutate a freeze.
type Store struct{ Root string }

func (s Store) Put(c Closure) error {
	id, err := c.CanonicalID()
	if err != nil {
		return err
	}
	if id != c.ID {
		return fmt.Errorf("closure identity mismatch: expected %s got %s", id, c.ID)
	}
	b, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(s.Root, 0o755); err != nil {
		return err
	}
	path := filepath.Join(s.Root, c.ID+".json")
	if old, err := os.ReadFile(path); err == nil {
		var existing Closure
		if json.Unmarshal(old, &existing) == nil && existing.ID == c.ID {
			return nil
		}
		return fmt.Errorf("closure path collision for %s", c.ID)
	} else if !os.IsNotExist(err) {
		return err
	}
	tmp, err := os.CreateTemp(s.Root, ".closure-*")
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

// Get loads a frozen closure and revalidates its identity and registry
// generation before handing it to planner or verifier code.
func (s Store) Get(id string, reg source.Registry) (Closure, error) {
	b, err := os.ReadFile(filepath.Join(s.Root, id+".json"))
	if err != nil {
		return Closure{}, err
	}
	var c Closure
	if err := json.Unmarshal(b, &c); err != nil {
		return Closure{}, err
	}
	if c.ID != id {
		return Closure{}, fmt.Errorf("stored closure identity invalid")
	}
	if err := c.Validate(reg); err != nil {
		return Closure{}, err
	}
	return c, nil
}
