package planner

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"restoreclock/evidence"
	"restoreclock/scope"
	"restoreclock/source"
)

type Clock interface{ Now() time.Time }

type RealClock struct{}

func (RealClock) Now() time.Time { return time.Now().UTC() }

type Builder struct{ Clock Clock }

func New(clock Clock) *Builder {
	if clock == nil {
		clock = RealClock{}
	}
	return &Builder{Clock: clock}
}

// Build chooses the latest boundary available to every active component and
// satisfying all transaction barriers. It records rejected later boundaries
// so an operator can explain why the cut moved backwards.
func (b *Builder) Build(reg source.Registry, all map[string]evidence.ComponentEvidence) (Plan, error) {
	if err := reg.Validate(); err != nil {
		return Plan{}, err
	}
	order, err := reg.RestoreOrder()
	if err != nil {
		return Plan{}, err
	}
	return b.build(reg, all, order, order, "", nil)
}

// BuildScoped plans a restore that is confined to a frozen closure. Evidence
// and cut selection consider only closure members, and barriers are evaluated
// only when every member of the barrier belongs to the closure. A barrier that
// crosses the closure boundary means the closure itself is malformed and the
// request is refused rather than silently split.
func (b *Builder) BuildScoped(reg source.Registry, sc scope.Closure, all map[string]evidence.ComponentEvidence) (Plan, error) {
	if err := reg.Validate(); err != nil {
		return Plan{}, err
	}
	if err := sc.Validate(reg); err != nil {
		return Plan{}, err
	}
	fullOrder, err := reg.RestoreOrder()
	if err != nil {
		return Plan{}, err
	}
	member := map[string]bool{}
	for _, id := range sc.Components {
		member[id] = true
	}
	order := make([]string, 0, len(sc.Components))
	for _, id := range fullOrder {
		if member[id] {
			order = append(order, id)
		}
	}
	if len(order) != len(sc.Components) {
		return Plan{}, errors.New("scope components do not match registry topology")
	}
	// Defense in depth: barrierFailure must never see a partially-in-scope
	// barrier, because that would split an atomic transaction.
	for _, barrier := range reg.Barriers {
		touches, fullyInside := false, true
		for _, id := range barrier.Components {
			if member[id] {
				touches = true
			} else {
				fullyInside = false
			}
		}
		if touches && !fullyInside {
			return Plan{}, fmt.Errorf("barrier %s crosses the frozen closure boundary; closure is not barrier-safe", barrier.ID)
		}
	}
	return b.build(reg, all, order, sc.Components, sc.ID, sc.Components)
}

func (b *Builder) build(reg source.Registry, all map[string]evidence.ComponentEvidence, order, frozenMembers []string, scopeID string, scopeComponents []string) (Plan, error) {
	registryID, err := reg.Identity()
	if err != nil {
		return Plan{}, err
	}
	reasons := []Reason{}
	sets := map[string]map[int64]time.Time{}
	candidates := map[int64]time.Time{}
	identities := map[string]string{}
	for _, id := range order {
		e, ok := all[id]
		if !ok {
			reasons = append(reasons, Reason{Component: id, Code: "missing_evidence", Detail: "active component has no evidence revision"})
			continue
		}
		if e.RegistryGeneration != reg.Generation {
			reasons = append(reasons, Reason{Component: id, Code: "generation_mismatch", Detail: fmt.Sprintf("evidence generation %d, registry %d", e.RegistryGeneration, reg.Generation)})
			continue
		}
		if err := e.Validate(); err != nil {
			reasons = append(reasons, Reason{Component: id, Code: "invalid_evidence", Detail: err.Error()})
			continue
		}
		if e.Revoked {
			reasons = append(reasons, Reason{Component: id, Code: "revoked_evidence", Detail: e.RevokeReason})
			continue
		}
		identity, err := e.Identity()
		if err != nil {
			return Plan{}, err
		}
		identities[id] = identity
		sets[id] = map[int64]time.Time{}
		for _, t := range e.CoverageTimes() {
			n := t.UTC().UnixNano()
			sets[id][n] = t.UTC()
			candidates[n] = t.UTC()
		}
	}
	if len(sets) != len(order) {
		return Plan{}, &NoCommonCut{Reasons: reasons}
	}
	times := make([]time.Time, 0, len(candidates))
	for _, t := range candidates {
		times = append(times, t)
	}
	sort.Slice(times, func(i, j int) bool { return times[i].After(times[j]) })
	for _, candidate := range times {
		available := true
		for _, id := range order {
			if _, ok := sets[id][candidate.UnixNano()]; !ok {
				available = false
				reasons = append(reasons, Reason{Component: id, Candidate: candidate, Code: "boundary_not_shared", Detail: "component cannot stop exactly at this evidence boundary"})
				break
			}
		}
		if !available {
			continue
		}
		if reason, ok := barrierFailure(reg, all, candidate, frozenMembers); ok {
			reasons = append(reasons, reason)
			continue
		}
		selections := map[string]evidence.Selection{}
		for _, id := range order {
			sel, err := all[id].SelectThrough(candidate)
			if err != nil {
				return Plan{}, fmt.Errorf("select %s: %w", id, err)
			}
			selections[id] = sel
		}
		plan := Plan{RegistryIdentity: registryID, RegistryGeneration: reg.Generation, CreatedAt: b.Clock.Now(), Cut: candidate,
			Order: append([]string(nil), order...), Selections: selections, EvidenceIdentities: identities, Reasons: compactReasons(reasons),
			ScopeID: scopeID, ScopeComponents: append([]string(nil), scopeComponents...)}
		plan.ID, err = plan.CanonicalID()
		return plan, err
	}
	return Plan{}, &NoCommonCut{Reasons: compactReasons(reasons)}
}

// barrierFailure checks only barriers whose members are all inside the frozen
// set. For whole-registry plans frozenMembers is the full active topology.
func barrierFailure(reg source.Registry, all map[string]evidence.ComponentEvidence, cut time.Time, frozenMembers []string) (Reason, bool) {
	inScope := map[string]bool{}
	for _, id := range frozenMembers {
		inScope[id] = true
	}
	for _, barrier := range reg.Barriers {
		fullyInside := true
		for _, component := range barrier.Components {
			if !inScope[component] {
				fullyInside = false
				break
			}
		}
		if !fullyInside {
			continue
		}
		byTx := map[string]map[string]bool{}
		atByTx := map[string]time.Time{}
		for _, component := range barrier.Components {
			for _, mark := range all[component].Barriers {
				if mark.BarrierID != barrier.ID || mark.At.After(cut) {
					continue
				}
				if byTx[mark.TxID] == nil {
					byTx[mark.TxID] = map[string]bool{}
				}
				byTx[mark.TxID][component] = true
				if mark.At.After(atByTx[mark.TxID]) {
					atByTx[mark.TxID] = mark.At
				}
			}
		}
		for tx, members := range byTx {
			if len(members) != len(barrier.Components) {
				return Reason{Candidate: cut, Code: "incomplete_barrier", Detail: fmt.Sprintf("barrier %s transaction %s has %d/%d members by %s", barrier.ID, tx, len(members), len(barrier.Components), atByTx[tx].Format(time.RFC3339Nano))}, true
			}
		}
	}
	return Reason{}, false
}

func compactReasons(in []Reason) []Reason {
	seen := map[string]bool{}
	out := make([]Reason, 0, len(in))
	for _, r := range in {
		key := r.Component + "|" + r.Code + "|" + r.Candidate.UTC().Format(time.RFC3339Nano) + "|" + r.Detail
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, r)
	}
	if len(out) > 100 {
		out = out[:100]
	}
	return out
}
