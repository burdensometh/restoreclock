// Package scope computes and freezes the recovery closure requested for a
// drill: the chosen components plus every upstream dependency they need, with
// transaction barriers pulled in as whole units. A closure is content-addressed
// and immutable; plans, runs and verification may only use its frozen member
// set.
package scope

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"restoreclock/source"
)

// Basis explains why a component belongs to the frozen closure.
type Basis string

const (
	// BasisRequested names a component the operator asked for directly.
	BasisRequested Basis = "requested"
	// BasisDependency names a component added because a member depends on it.
	BasisDependency Basis = "upstream_dependency"
	// BasisBarrier names a component added to keep a transaction barrier whole.
	BasisBarrier Basis = "barrier_member"
)

// Inclusion records one closure member and the reason it had to be included.
type Inclusion struct {
	Component string `json:"component"`
	Basis     Basis  `json:"basis"`
	// Because names the dependency consumer or barrier that pulled the member
	// in. It is empty for explicitly requested components.
	Because string `json:"because,omitempty"`
}

// Exclusion records a requested component that cannot participate in a live
// restore, with the reason the operator needs on the drill ticket.
type Exclusion struct {
	Component string `json:"component"`
	Code      string `json:"code"`
	Detail    string `json:"detail"`
}

// Closure is the frozen answer to a scoped recovery request.
type Closure struct {
	ID                 string    `json:"id"`
	RegistryIdentity   string    `json:"registry_identity"`
	RegistryGeneration uint64    `json:"registry_generation"`
	CreatedAt          time.Time `json:"created_at"`
	Requested          []string  `json:"requested"`
	// Components holds the frozen member set in registry restore order, which
	// is the only order plans and runs are allowed to use.
	Components []string    `json:"components"`
	Inclusions []Inclusion `json:"inclusions"`
	Exclusions []Exclusion `json:"exclusions,omitempty"`
}

// ErrEmptyRequest reports that no live component was requested.
var ErrEmptyRequest = errors.New("recovery scope request is empty")

// Builder freezes closures against one registry generation.
type Builder struct{ Clock Clock }

type Clock interface{ Now() time.Time }

type realClock struct{}

func (realClock) Now() time.Time { return time.Now().UTC() }

func NewBuilder(clock Clock) *Builder {
	if clock == nil {
		clock = realClock{}
	}
	return &Builder{Clock: clock}
}

// Compute resolves requested component ids into a frozen closure. Unknown ids
// are hard request errors; retired ids are rejected from live restore and
// returned as exclusions rather than silently dragging old components in.
func (b *Builder) Compute(reg source.Registry, requested []string) (Closure, error) {
	if err := reg.Validate(); err != nil {
		return Closure{}, err
	}
	registryID, err := reg.Identity()
	if err != nil {
		return Closure{}, err
	}
	inputs := uniqueSorted(requested)
	if len(inputs) == 0 {
		return Closure{}, ErrEmptyRequest
	}

	components := map[string]source.Component{}
	for _, c := range reg.Components {
		components[c.ID] = c
	}
	exclusions := []Exclusion{}
	seed := make([]string, 0, len(inputs))
	for _, id := range inputs {
		c, ok := components[id]
		if !ok {
			return Closure{}, fmt.Errorf("unknown component %q: no registry entry in generation %d", id, reg.Generation)
		}
		if c.Retired {
			// Retired components stay readable through their old runs but can
			// never be part of a new restore closure.
			exclusions = append(exclusions, Exclusion{Component: id, Code: "retired_component", Detail: "retired components are read-only for historical runs and cannot be restored"})
			continue
		}
		seed = append(seed, id)
	}
	if len(seed) == 0 {
		return Closure{}, fmt.Errorf("%w: every requested component is retired", ErrEmptyRequest)
	}

	members := map[string]bool{}
	basis := map[string]Inclusion{}
	for _, id := range seed {
		members[id] = true
		basis[id] = Inclusion{Component: id, Basis: BasisRequested}
	}

	// Fixed point: upstream dependencies are pulled in transitively, and any
	// barrier touching a member must be included with its whole member set.
	// Registry validation guarantees barriers never reference retired
	// components and that active components only depend on active ones.
	queue := append([]string(nil), seed...)
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		c := components[id]
		for _, dep := range c.Dependencies {
			if members[dep] {
				continue
			}
			members[dep] = true
			basis[dep] = Inclusion{Component: dep, Basis: BasisDependency, Because: id}
			queue = append(queue, dep)
		}
		for _, barrier := range reg.Barriers {
			if !contains(barrier.Components, id) {
				continue
			}
			for _, member := range barrier.Components {
				if members[member] {
					continue
				}
				members[member] = true
				basis[member] = Inclusion{Component: member, Basis: BasisBarrier, Because: barrier.ID}
				queue = append(queue, member)
			}
		}
	}

	order, err := reg.RestoreOrder()
	if err != nil {
		return Closure{}, err
	}
	frozen := make([]string, 0, len(members))
	for _, id := range order {
		if members[id] {
			frozen = append(frozen, id)
		}
	}
	inclusions := make([]Inclusion, 0, len(frozen))
	for _, id := range frozen {
		inclusions = append(inclusions, basis[id])
	}
	sort.Slice(exclusions, func(i, j int) bool { return exclusions[i].Component < exclusions[j].Component })

	closure := Closure{
		RegistryIdentity:   registryID,
		RegistryGeneration: reg.Generation,
		CreatedAt:          b.Clock.Now(),
		Requested:          inputs,
		Components:         frozen,
		Inclusions:         inclusions,
		Exclusions:         exclusions,
	}
	id, err := closure.CanonicalID()
	if err != nil {
		return Closure{}, err
	}
	closure.ID = id
	return closure, nil
}

// CanonicalID hashes every decision-bearing field so two requests with the
// same answer share one frozen closure identity.
func (c Closure) CanonicalID() (string, error) {
	copyC := c
	copyC.ID = ""
	copyC.CreatedAt = time.Time{}
	b, err := json.Marshal(copyC)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// Validate checks a loaded closure against the registry generation it was
// frozen for. It guards against tampered or cross-generation frozen files.
func (c Closure) Validate(reg source.Registry) error {
	if c.ID == "" {
		return errors.New("closure identity is missing")
	}
	actual, err := c.CanonicalID()
	if err != nil {
		return err
	}
	if actual != c.ID {
		return fmt.Errorf("closure identity invalid: expected %s got %s", actual, c.ID)
	}
	if c.RegistryGeneration != reg.Generation {
		return fmt.Errorf("closure frozen for registry generation %d, current is %d", c.RegistryGeneration, reg.Generation)
	}
	registryID, err := reg.Identity()
	if err != nil {
		return err
	}
	if registryID != c.RegistryIdentity {
		return errors.New("closure registry identity does not match current registry")
	}
	active := map[string]bool{}
	for _, id := range reg.ActiveIDs() {
		active[id] = true
	}
	seen := map[string]bool{}
	for _, inc := range c.Inclusions {
		if !active[inc.Component] {
			return fmt.Errorf("closure member %s is not an active registry component", inc.Component)
		}
		if seen[inc.Component] {
			return fmt.Errorf("closure repeats component %s", inc.Component)
		}
		seen[inc.Component] = true
	}
	if len(seen) != len(c.Components) {
		return errors.New("closure inclusions do not match frozen components")
	}
	for _, id := range c.Components {
		if !seen[id] {
			return fmt.Errorf("closure component %s has no inclusion record", id)
		}
	}
	return nil
}

func uniqueSorted(in []string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(in))
	for _, v := range in {
		if v == "" || seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	sort.Strings(out)
	return out
}

func contains(set []string, v string) bool {
	for _, x := range set {
		if x == v {
			return true
		}
	}
	return false
}
