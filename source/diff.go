package source

import (
	"fmt"
	"sort"
)

type ChangeKind string

const (
	Added       ChangeKind = "ADDED"
	Removed     ChangeKind = "REMOVED"
	Changed     ChangeKind = "CHANGED"
	Retired     ChangeKind = "RETIRED"
	Reactivated ChangeKind = "REACTIVATED"
)

type Change struct {
	Component string     `json:"component"`
	Kind      ChangeKind `json:"kind"`
	Fields    []string   `json:"fields,omitempty"`
	Affected  []string   `json:"affected"`
}

// Diff explains registry evolution and computes downstream consumers whose
// plans must be invalidated. It is deliberately graph-aware: changing an
// accounts adapter invalidates ledger and catalog even if their rows did not
// change in the registry document.
func Diff(before, after Registry) ([]Change, error) {
	if err := before.Validate(); err != nil {
		return nil, fmt.Errorf("before: %w", err)
	}
	if err := after.Validate(); err != nil {
		return nil, fmt.Errorf("after: %w", err)
	}
	a := map[string]Component{}
	b := map[string]Component{}
	for _, c := range before.Components {
		a[c.ID] = c
	}
	for _, c := range after.Components {
		b[c.ID] = c
	}
	ids := map[string]bool{}
	for id := range a {
		ids[id] = true
	}
	for id := range b {
		ids[id] = true
	}
	ordered := make([]string, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	changes := []Change{}
	for _, id := range ordered {
		old, oldOK := a[id]
		next, newOK := b[id]
		var kind ChangeKind
		fields := []string{}
		switch {
		case !oldOK && newOK:
			kind = Added
			fields = []string{"component"}
		case oldOK && !newOK:
			kind = Removed
			fields = []string{"component"}
		default:
			if old.Retired != next.Retired {
				if next.Retired {
					kind = Retired
				} else {
					kind = Reactivated
				}
				fields = append(fields, "retired")
			}
			if old.Kind != next.Kind {
				kind = Changed
				fields = append(fields, "kind")
			}
			if old.Format != next.Format {
				kind = Changed
				fields = append(fields, "format")
			}
			if old.Required != next.Required {
				kind = Changed
				fields = append(fields, "required")
			}
			if !sameSet(old.Dependencies, next.Dependencies) {
				kind = Changed
				fields = append(fields, "dependencies")
			}
		}
		if kind == "" {
			continue
		}
		sort.Strings(fields)
		changes = append(changes, Change{Component: id, Kind: kind, Fields: fields, Affected: after.Downstream(id)})
	}
	if !sameBarriers(before.Barriers, after.Barriers) {
		members := map[string]bool{}
		for _, x := range before.Barriers {
			for _, id := range x.Components {
				members[id] = true
			}
		}
		for _, x := range after.Barriers {
			for _, id := range x.Components {
				members[id] = true
			}
		}
		for id := range members {
			changes = append(changes, Change{Component: id, Kind: Changed, Fields: []string{"barriers"}, Affected: after.Downstream(id)})
		}
	}
	sort.Slice(changes, func(i, j int) bool {
		if changes[i].Component == changes[j].Component {
			return changes[i].Fields[0] < changes[j].Fields[0]
		}
		return changes[i].Component < changes[j].Component
	})
	return changes, nil
}

func (r Registry) Downstream(id string) []string {
	children := map[string][]string{}
	for _, c := range r.Components {
		if c.Retired {
			continue
		}
		for _, dep := range c.Dependencies {
			children[dep] = append(children[dep], c.ID)
		}
	}
	seen := map[string]bool{id: true}
	queue := []string{id}
	out := []string{}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		sort.Strings(children[cur])
		for _, child := range children[cur] {
			if seen[child] {
				continue
			}
			seen[child] = true
			out = append(out, child)
			queue = append(queue, child)
		}
	}
	sort.Strings(out)
	return out
}

func sameSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	aa := append([]string(nil), a...)
	bb := append([]string(nil), b...)
	sort.Strings(aa)
	sort.Strings(bb)
	for i := range aa {
		if aa[i] != bb[i] {
			return false
		}
	}
	return true
}
func sameBarriers(a, b []Barrier) bool {
	if len(a) != len(b) {
		return false
	}
	norm := func(in []Barrier) []Barrier {
		x := append([]Barrier(nil), in...)
		for i := range x {
			x[i].Components = append([]string(nil), x[i].Components...)
			sort.Strings(x[i].Components)
		}
		sort.Slice(x, func(i, j int) bool { return x[i].ID < x[j].ID })
		return x
	}
	aa, bb := norm(a), norm(b)
	for i := range aa {
		if aa[i].ID != bb[i].ID || !sameSet(aa[i].Components, bb[i].Components) {
			return false
		}
	}
	return true
}
