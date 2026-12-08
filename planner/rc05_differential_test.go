package planner

import (
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"testing"
	"time"

	"restoreclock/evidence"
	"restoreclock/source"
)

// rc05LegacyBuild is a verbatim replica of the pre-cursor Build sweep from
// baseline commit a22d76a (map keyed by UnixNano + fully sorted union pool).
// It is the differential oracle for the cursor rewrite.
func rc05LegacyBuild(clock Clock, reg source.Registry, all map[string]evidence.ComponentEvidence) (Plan, error) {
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
		plan := Plan{RegistryIdentity: registryID, RegistryGeneration: reg.Generation, CreatedAt: clock.Now(), Cut: candidate,
			Order: append([]string(nil), order...), Selections: selections, EvidenceIdentities: identities, Reasons: compactReasons(reasons)}
		plan.ID, err = plan.CanonicalID()
		return plan, err
	}
	return Plan{}, &NoCommonCut{Reasons: compactReasons(reasons)}
}

type rc05MessyGen struct {
	r   source.Registry
	all map[string]evidence.ComponentEvidence
}

// rc05MessyFixture generates valid-or-invalid evidence exercising shuffled
// segment storage, non-UTC locations, duplicate boundaries, random barrier
// completeness, revocation, generation drift and missing components.
func rc05MessyFixture(seed int64) rc05MessyGen {
	rng := rand.New(rand.NewSource(seed))
	t0 := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	nComp := 2 + rng.Intn(3)
	ids := make([]string, nComp)
	comps := make([]source.Component, nComp)
	for i := 0; i < nComp; i++ {
		ids[i] = fmt.Sprintf("c%d", i)
		c := source.Component{ID: ids[i], Kind: "kind", Format: 2, Required: true}
		if i > 0 && rng.Intn(2) == 0 {
			c.Dependencies = []string{ids[i-1]}
		}
		comps[i] = c
	}
	barriers := []source.Barrier{}
	for b := 0; b < rng.Intn(3); b++ {
		members := []string{}
		for _, id := range ids {
			if rng.Intn(2) == 0 {
				members = append(members, id)
			}
		}
		if len(members) < 2 {
			members = []string{ids[0], ids[nComp-1]}
		}
		barriers = append(barriers, source.Barrier{ID: fmt.Sprintf("bar%d", b), Components: members})
	}
	reg := source.Registry{Generation: 1, CreatedAt: t0, Components: comps, Barriers: barriers}
	loc := time.UTC
	if rng.Intn(3) == 0 {
		loc = time.FixedZone("rc05", 3600*rng.Intn(5)-2*3600)
	}
	all := map[string]evidence.ComponentEvidence{}
	for _, id := range ids {
		snapAt := t0.Add(time.Duration(rng.Intn(300)) * time.Second).In(loc)
		e := evidence.ComponentEvidence{ComponentID: id, RegistryGeneration: 1, Revision: 1 + uint64(rng.Intn(3)), CollectedAt: t0,
			Snapshot: evidence.Snapshot{ID: "s-" + id, ComponentID: id, Generation: 1, At: snapAt, LastSeq: 1, Digest: "d", Path: "p", Format: 2}}
		wantSeq := uint64(2)
		lastTime := snapAt
		for s := 0; s < rng.Intn(45); s++ {
			span := uint64(1 + rng.Intn(3))
			dur := []time.Duration{0, time.Second, 2 * time.Second, 7 * time.Second, 30 * time.Second, 90 * time.Second}[rng.Intn(6)]
			from := lastTime
			through := from.Add(dur)
			e.Segments = append(e.Segments, evidence.Segment{
				ID: fmt.Sprintf("%s-seg%d", id, s), ComponentID: id, Generation: 1,
				From: from, Through: through, FirstSeq: wantSeq, LastSeq: wantSeq + span - 1,
				Digest: "d", Path: "p", Format: 2,
			})
			wantSeq += span
			lastTime = through
		}
		boundaries := []time.Time{snapAt}
		for _, s := range e.Segments {
			boundaries = append(boundaries, s.Through)
		}
		for _, b := range barriers {
			member := false
			for _, m := range b.Components {
				if m == id {
					member = true
				}
			}
			if !member {
				continue
			}
			for k := 0; k < rng.Intn(4); k++ {
				tx := []string{"txA", "txB", "txC"}[rng.Intn(3)]
				at := boundaries[rng.Intn(len(boundaries))]
				e.Barriers = append(e.Barriers, evidence.BarrierMark{BarrierID: b.ID, TxID: tx, At: at, Component: id})
			}
		}
		if rng.Intn(10) == 0 {
			e.Revoked = true
			e.RevokeReason = "test revoke"
		}
		if rng.Intn(10) == 0 {
			e.RegistryGeneration = 2
		}
		if rng.Intn(8) == 0 && len(e.Segments) > 1 {
			rng.Shuffle(len(e.Segments), func(i, j int) { e.Segments[i], e.Segments[j] = e.Segments[j], e.Segments[i] })
		}
		all[id] = e
	}
	if rng.Intn(6) == 0 {
		delete(all, ids[rng.Intn(len(ids))])
	}
	return rc05MessyGen{r: reg, all: all}
}

// TestRC05DifferentialCursorVsBaselineSweep compares the cursor Build with a
// verbatim replica of the baseline map/sort Build on thousands of randomized
// fixtures. Full Plans (including IDs and ordered reasons) must be equal.
func TestRC05DifferentialCursorVsBaselineSweep(t *testing.T) {
	clock := rc05FixedClock{t: time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)}
	for seed := int64(1); seed <= 1500; seed++ {
		g := rc05MessyFixture(seed)
		got, errNew := New(clock).Build(g.r, g.all)
		want, errOld := rc05LegacyBuild(clock, g.r, g.all)
		if (errNew == nil) != (errOld == nil) {
			t.Fatalf("seed=%d error mismatch new=%v old=%v", seed, errNew, errOld)
		}
		if errNew != nil {
			var noNew *NoCommonCut
			var noOld *NoCommonCut
			if !errors.As(errNew, &noNew) {
				t.Fatalf("seed=%d new err not NoCommonCut: %T %v", seed, errNew, errNew)
			}
			if !errors.As(errOld, &noOld) {
				t.Fatalf("seed=%d old err not NoCommonCut: %T %v", seed, errOld, errOld)
			}
			if !reflect.DeepEqual(noNew.Reasons, noOld.Reasons) {
				t.Fatalf("seed=%d reasons mismatch\nnew=%+v\nold=%+v", seed, noNew.Reasons, noOld.Reasons)
			}
			continue
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("seed=%d plan mismatch\nnew cut=%s id=%s reasons=%d\nold cut=%s id=%s reasons=%d",
				seed, got.Cut, got.ID, len(got.Reasons), want.Cut, want.ID, len(want.Reasons))
			for i := range got.Reasons {
				var oldReason Reason
				if i < len(want.Reasons) {
					oldReason = want.Reasons[i]
				}
				if !reflect.DeepEqual(got.Reasons[i], oldReason) {
					t.Fatalf("seed=%d reason[%d] new=%+v old=%+v", seed, i, got.Reasons[i], oldReason)
				}
			}
		}
	}
}

// rc05ParityFixture generates only fully eligible evidence: an aligned common
// timeline in most seeds (so shared cuts exist and barriers push the cut
// backwards) and independent timelines otherwise (no-common-boundary paths).
func rc05ParityFixture(seed int64) (source.Registry, map[string]evidence.ComponentEvidence) {
	rng := rand.New(rand.NewSource(seed + 90000))
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	nComp := 2 + rng.Intn(3)
	ids := make([]string, nComp)
	comps := make([]source.Component, nComp)
	for i := 0; i < nComp; i++ {
		ids[i] = fmt.Sprintf("p%d", i)
		c := source.Component{ID: ids[i], Kind: "kind", Format: 2, Required: true}
		if i > 0 && rng.Intn(2) == 0 {
			c.Dependencies = []string{ids[i-1]}
		}
		comps[i] = c
	}
	barriers := []source.Barrier{}
	for b := 0; b < rng.Intn(3); b++ {
		members := []string{}
		for _, id := range ids {
			if rng.Intn(2) == 0 {
				members = append(members, id)
			}
		}
		if len(members) < 2 {
			members = []string{ids[0], ids[nComp-1]}
		}
		barriers = append(barriers, source.Barrier{ID: fmt.Sprintf("pb%d", b), Components: members})
	}
	reg := source.Registry{Generation: 1, CreatedAt: t0, Components: comps, Barriers: barriers}

	aligned := rng.Intn(10) < 7
	maxSeg := 1 + rng.Intn(25)
	durations := make([]time.Duration, maxSeg)
	choices := []time.Duration{0, time.Second, 3 * time.Second, 15 * time.Second, time.Minute}
	for i := range durations {
		durations[i] = choices[rng.Intn(len(choices))]
	}
	all := map[string]evidence.ComponentEvidence{}
	for ci, id := range ids {
		loc := time.UTC
		if rng.Intn(5) == 0 {
			loc = time.FixedZone("pz", 3600)
		}
		e := evidence.ComponentEvidence{ComponentID: id, RegistryGeneration: 1, Revision: 1, CollectedAt: t0,
			Snapshot: evidence.Snapshot{ID: "ps-" + id, ComponentID: id, Generation: 1, At: t0.In(loc), LastSeq: 1, Digest: "d", Path: "p", Format: 2}}
		m := maxSeg
		if !aligned {
			m = rng.Intn(maxSeg + 1)
		} else if ci > 0 {
			m = rng.Intn(maxSeg + 1) // components may stop at different prefixes
		}
		wantSeq := uint64(2)
		last := t0.In(loc)
		cum := t0
		for s := 0; s < m; s++ {
			var through time.Time
			if aligned {
				cum = cum.Add(durations[s])
				through = cum.In(loc)
			} else {
				through = last.Add(choices[rng.Intn(len(choices))])
			}
			e.Segments = append(e.Segments, evidence.Segment{
				ID: fmt.Sprintf("%s-ps%d", id, s), ComponentID: id, Generation: 1,
				From: last, Through: through, FirstSeq: wantSeq, LastSeq: wantSeq,
				Digest: "d", Path: "p", Format: 2,
			})
			wantSeq++
			last = through
		}
		boundaries := []time.Time{e.Snapshot.At}
		for _, s := range e.Segments {
			boundaries = append(boundaries, s.Through)
		}
		for _, b := range barriers {
			member := false
			for _, mm := range b.Components {
				if mm == id {
					member = true
				}
			}
			if !member {
				continue
			}
			for k := 0; k < rng.Intn(5); k++ {
				tx := []string{"t1", "t2"}[rng.Intn(2)]
				at := boundaries[rng.Intn(len(boundaries))]
				e.Barriers = append(e.Barriers, evidence.BarrierMark{BarrierID: b.ID, TxID: tx, At: at, Component: id})
			}
		}
		if rng.Intn(6) == 0 && len(e.Segments) > 1 {
			rng.Shuffle(len(e.Segments), func(i, j int) { e.Segments[i], e.Segments[j] = e.Segments[j], e.Segments[i] })
		}
		all[id] = e
	}
	return reg, all
}

// TestRC05RandomBuildMatchesReferenceCut compares the cursor Build cut with
// ReferenceCut on hundreds of fully eligible randomized fixtures, including
// no-common-boundary and barrier-fallback cases.
func TestRC05RandomBuildMatchesReferenceCut(t *testing.T) {
	clk := rc05FixedClock{t: time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)}
	cases := 0
	noCutCases := 0
	for seed := int64(1); seed <= 500; seed++ {
		r, all := rc05ParityFixture(seed)
		p, err := New(clk).Build(r, all)
		ref, ok := ReferenceCut(r, all)
		if ok {
			cases++
			if err != nil {
				t.Fatalf("seed=%d Build error but ReferenceCut found cut %s: %v", seed, ref, err)
			}
			if !p.Cut.Equal(ref) {
				t.Fatalf("seed=%d cut mismatch: Build=%s ReferenceCut=%s", seed, p.Cut, ref)
			}
		} else {
			noCutCases++
			if err == nil {
				t.Fatalf("seed=%d Build returned %s but ReferenceCut found no cut", seed, p.Cut)
			}
			var no *NoCommonCut
			if !errors.As(err, &no) {
				t.Fatalf("seed=%d error %T %v is not NoCommonCut", seed, err, err)
			}
			if len(no.Reasons) == 0 {
				t.Fatalf("seed=%d NoCommonCut carries no reasons", seed)
			}
		}
	}
	if cases == 0 || noCutCases == 0 {
		t.Fatalf("random parity coverage too narrow: shared=%d no-cut=%d", cases, noCutCases)
	}
	t.Logf("random ReferenceCut parity: %d shared-cut cases, %d no-cut cases", cases, noCutCases)
}
