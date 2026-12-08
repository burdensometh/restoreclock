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

// EvidenceIssue 描述单个组件证据账的存储级故障（如链断裂点）。规划器把
// 它转成该组件的解释性 Reason，而不是让整个规划进程失败，从而实现
// “损坏或断链只隔离对应组件”。
type EvidenceIssue struct {
	Code   string
	Detail string
}

// Build chooses the latest boundary available to every active component and
// satisfying all transaction barriers. It records rejected later boundaries
// so an operator can explain why the cut moved backwards.
func (b *Builder) Build(reg source.Registry, all map[string]evidence.ComponentEvidence) (Plan, error) {
	return b.BuildWithIssues(reg, all, nil)
}

// BuildWithIssues 与 Build 相同，但额外接受按组件给出的证据账故障；这些
// 故障以 reason 形式进入 NoCommonCut，不影响其他组件参与选 cut。
func (b *Builder) BuildWithIssues(reg source.Registry, all map[string]evidence.ComponentEvidence, issues map[string]EvidenceIssue) (Plan, error) {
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
	sets := map[string]map[int64]time.Time{}
	candidates := map[int64]time.Time{}
	identities := map[string]string{}
	for _, id := range order {
		if issue, ok := issues[id]; ok {
			code := issue.Code
			if code == "" {
				code = "evidence_chain_broken"
			}
			reasons = append(reasons, Reason{Component: id, Code: code, Detail: issue.Detail})
			continue
		}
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
		if reason, ok := barrierFailure(reg, all, candidate); ok {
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
			Order: append([]string(nil), order...), Selections: selections, EvidenceIdentities: identities, Reasons: compactReasons(reasons)}
		plan.ID, err = plan.CanonicalID()
		return plan, err
	}
	return Plan{}, &NoCommonCut{Reasons: compactReasons(reasons)}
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
