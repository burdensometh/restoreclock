package planner

import (
	"fmt"
	"sort"
	"time"

	"restoreclock/evidence"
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
	registryID, err := reg.Identity()
	if err != nil {
		return Plan{}, err
	}
	order, err := reg.RestoreOrder()
	if err != nil {
		return Plan{}, err
	}
	reasons := []Reason{}
	identities := map[string]string{}
	eligible := []string{}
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
		eligible = append(eligible, id)
	}
	if len(eligible) != len(order) {
		return Plan{}, &NoCommonCut{Reasons: reasons}
	}
	// The common-cut sweep is a bounded-memory interval cursor: one positional
	// cursor per component walks its snapshot/segment boundaries in descending
	// order. No union pool, coverage maps or full evidence copies are built
	// here, and the cursor is freshly constructed for this evidence revision,
	// so a later revision can never reuse stale positions.
	cursor := newCutCursor(order, all)
	var candidate time.Time
	found := false
	for {
		cand, ok := cursor.Next()
		if !ok {
			break
		}
		if !cand.Shared {
			reasons = append(reasons, Reason{Component: cand.Missing, Candidate: cand.Time, Code: "boundary_not_shared", Detail: "component cannot stop exactly at this evidence boundary"})
			continue
		}
		if reason, bad := barrierFailure(reg, all, cand.Time); bad {
			reasons = append(reasons, reason)
			continue
		}
		candidate = cand.Time
		found = true
		break
	}
	if !found {
		return Plan{}, &NoCommonCut{Reasons: compactReasons(reasons)}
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
		Order: append([]string(nil), order...), Selections: selections, EvidenceIdentities: identities, Reasons: compactReasons(reasons)}
	plan.ID, err = plan.CanonicalID()
	return plan, err
}

func barrierFailure(reg source.Registry, all map[string]evidence.ComponentEvidence, cut time.Time) (Reason, bool) {
	for _, barrier := range reg.Barriers {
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
		// Iterate transactions in a fixed order so the reported incomplete
		// barrier reason (and therefore the plan identity) does not depend on
		// Go map iteration order when several transactions are incomplete.
		txs := make([]string, 0, len(byTx))
		for tx := range byTx {
			txs = append(txs, tx)
		}
		sort.Strings(txs)
		for _, tx := range txs {
			members := byTx[tx]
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
