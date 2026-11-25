package source

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

const CurrentFormat = 2

// Component describes a recoverable data owner. Dependencies must be restored
// before this component and are part of the same common-cut calculation.
type Component struct {
	ID           string   `json:"id"`
	Kind         string   `json:"kind"`
	Format       int      `json:"format"`
	Dependencies []string `json:"dependencies,omitempty"`
	Required     bool     `json:"required"`
	Retired      bool     `json:"retired,omitempty"`
}

// Barrier names a set of components whose records at a transaction time must
// appear atomically in a recovered state.
type Barrier struct {
	ID         string   `json:"id"`
	Components []string `json:"components"`
}

type Registry struct {
	Generation uint64      `json:"generation"`
	CreatedAt  time.Time   `json:"created_at"`
	Components []Component `json:"components"`
	Barriers   []Barrier   `json:"barriers,omitempty"`
}

func (r Registry) Component(id string) (Component, bool) {
	for _, c := range r.Components {
		if c.ID == id {
			return c, true
		}
	}
	return Component{}, false
}

func (r Registry) ActiveIDs() []string {
	ids := make([]string, 0, len(r.Components))
	for _, c := range r.Components {
		if !c.Retired {
			ids = append(ids, c.ID)
		}
	}
	sort.Strings(ids)
	return ids
}

func (r Registry) Validate() error {
	if r.Generation == 0 {
		return errors.New("registry generation must be non-zero")
	}
	if len(r.Components) == 0 {
		return errors.New("registry has no components")
	}
	seen := map[string]Component{}
	for _, c := range r.Components {
		if strings.TrimSpace(c.ID) == "" || strings.TrimSpace(c.Kind) == "" {
			return errors.New("component id and kind are required")
		}
		if c.Format < 1 || c.Format > CurrentFormat {
			return fmt.Errorf("component %s has unsupported format %d", c.ID, c.Format)
		}
		if _, ok := seen[c.ID]; ok {
			return fmt.Errorf("duplicate component %q", c.ID)
		}
		seen[c.ID] = c
	}
	for _, c := range r.Components {
		depSeen := map[string]bool{}
		for _, dep := range c.Dependencies {
			if dep == c.ID {
				return fmt.Errorf("component %s depends on itself", c.ID)
			}
			parent, ok := seen[dep]
			if !ok {
				return fmt.Errorf("component %s depends on unknown %s", c.ID, dep)
			}
			if c.Retired && !parent.Retired {
				// A retired child may retain historical dependencies without
				// affecting new plans; this is intentionally allowed.
			}
			if depSeen[dep] {
				return fmt.Errorf("component %s repeats dependency %s", c.ID, dep)
			}
			depSeen[dep] = true
		}
	}
	if _, err := r.RestoreOrder(); err != nil {
		return err
	}
	barriers := map[string]bool{}
	for _, b := range r.Barriers {
		if b.ID == "" || barriers[b.ID] {
			return fmt.Errorf("barrier id is empty or duplicated: %q", b.ID)
		}
		barriers[b.ID] = true
		if len(b.Components) < 2 {
			return fmt.Errorf("barrier %s needs at least two components", b.ID)
		}
		members := map[string]bool{}
		for _, id := range b.Components {
			c, ok := seen[id]
			if !ok || c.Retired {
				return fmt.Errorf("barrier %s references inactive component %s", b.ID, id)
			}
			if members[id] {
				return fmt.Errorf("barrier %s repeats component %s", b.ID, id)
			}
			members[id] = true
		}
	}
	return nil
}

// RestoreOrder returns active dependencies before their consumers. Equal
// choices are sorted so plan identities remain stable across processes.
func (r Registry) RestoreOrder() ([]string, error) {
	active := map[string]Component{}
	indegree := map[string]int{}
	children := map[string][]string{}
	for _, c := range r.Components {
		if !c.Retired {
			active[c.ID] = c
			indegree[c.ID] = 0
		}
	}
	for _, c := range active {
		for _, dep := range c.Dependencies {
			if _, ok := active[dep]; !ok {
				return nil, fmt.Errorf("active component %s depends on inactive %s", c.ID, dep)
			}
			indegree[c.ID]++
			children[dep] = append(children[dep], c.ID)
		}
	}
	ready := []string{}
	for id, n := range indegree {
		if n == 0 {
			ready = append(ready, id)
		}
	}
	sort.Strings(ready)
	order := make([]string, 0, len(active))
	for len(ready) > 0 {
		id := ready[0]
		ready = ready[1:]
		order = append(order, id)
		sort.Strings(children[id])
		for _, child := range children[id] {
			indegree[child]--
			if indegree[child] == 0 {
				ready = append(ready, child)
				sort.Strings(ready)
			}
		}
	}
	if len(order) != len(active) {
		return nil, errors.New("component dependency graph contains a cycle")
	}
	return order, nil
}

func (r Registry) Identity() (string, error) {
	if err := r.Validate(); err != nil {
		return "", err
	}
	copyR := r
	sort.Slice(copyR.Components, func(i, j int) bool { return copyR.Components[i].ID < copyR.Components[j].ID })
	for i := range copyR.Components {
		sort.Strings(copyR.Components[i].Dependencies)
	}
	sort.Slice(copyR.Barriers, func(i, j int) bool { return copyR.Barriers[i].ID < copyR.Barriers[j].ID })
	for i := range copyR.Barriers {
		sort.Strings(copyR.Barriers[i].Components)
	}
	b, err := json.Marshal(copyR)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}
