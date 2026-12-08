// Package migrate carries a v1 RestoreClock deployment onto v2 material.
//
// A v1 registry and v1 evidence records decode, but they cannot produce v2
// planning material: the registry carries no barrier membership, and each
// evidence record declares only a final sequence and timestamp without the
// real segment boundaries behind them. The migrator rebuilds both from
// explicit operator input and the original payload entries:
//
//   - barrier membership comes only from the supplied mapping, never from
//     inference;
//   - sequence and time boundaries are re-scanned from the original
//     snapshot and segment entries, so every coverage claim in the new
//     revisions is backed by real bytes;
//   - new evidence revisions are written first and the registry generation
//     is switched last, so a reader either sees the old world or the new
//     one, never a half-switched registry;
//   - every step is idempotent: an interrupted run resumes by comparing
//     durable state with the deterministic target, never by appending
//     blindly;
//   - existing plans and runs keep their v1 identities: the migration only
//     adds revisions and a new generation, it never rewrites history;
//   - coverage the v1 records declared but the original entries cannot
//     substantiate is dropped from the new revisions and reported, never
//     carried forward as verified.
package migrate

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"restoreclock/evidence"
	"restoreclock/source"
)

const (
	// ActionWritten marks a component whose new revision was written during
	// this run.
	ActionWritten = "written"
	// ActionExisting marks a component whose target revision already existed
	// with identical content; nothing was written for it.
	ActionExisting = "already_present"
)

// ComponentSource names the original entries a component's coverage is
// re-scanned from. Paths are used as given.
type ComponentSource struct {
	Snapshot string   `json:"snapshot"`
	Segments []string `json:"segments,omitempty"`
}

// Mapping is the explicit operator input to the migration. Barrier
// membership is taken from here and only from here; the migrator never
// infers it. CollectedAt optionally pins the collection timestamp written
// into the new revisions; when zero, each component keeps the collection
// timestamp of its current latest revision, which keeps re-runs
// deterministic.
type Mapping struct {
	Barriers    []source.Barrier           `json:"barriers,omitempty"`
	Components  map[string]ComponentSource `json:"components"`
	CollectedAt time.Time                  `json:"collected_at,omitempty"`
}

// ComponentReport describes what the migration did for one component.
type ComponentReport struct {
	Component        string    `json:"component"`
	Action           string    `json:"action"`
	OldGeneration    uint64    `json:"old_generation"`
	OldRevision      uint64    `json:"old_revision"`
	NewGeneration    uint64    `json:"new_generation"`
	NewRevision      uint64    `json:"new_revision"`
	EvidenceIdentity string    `json:"evidence_identity,omitempty"`
	DeclaredThrough  time.Time `json:"declared_through,omitempty"`
	DeclaredSeq      uint64    `json:"declared_seq,omitempty"`
	VerifiedThrough  time.Time `json:"verified_through"`
	VerifiedSeq      uint64    `json:"verified_seq"`
	Segments         int       `json:"segments"`
	BarrierMarks     int       `json:"barrier_marks"`
	DroppedCoverage  string    `json:"dropped_coverage,omitempty"`
}

// Report describes one migration run. It is returned even on failure, with
// the components processed so far filled in.
type Report struct {
	RegistryGenerationBefore uint64            `json:"registry_generation_before"`
	RegistryGenerationAfter  uint64            `json:"registry_generation_after"`
	RegistryIdentityBefore   string            `json:"registry_identity_before,omitempty"`
	RegistryIdentityAfter    string            `json:"registry_identity_after,omitempty"`
	RegistrySwitched         bool              `json:"registry_switched"`
	AlreadyMigrated          bool              `json:"already_migrated"`
	Components               []ComponentReport `json:"components"`
}

// Migrator rewrites a deployment onto v2 material using only the public
// store contracts, so every write keeps the stores' atomicity and
// generation/revision checks.
type Migrator struct {
	Registry *source.Store
	Evidence *evidence.Store
	Now      func() time.Time
}

// Run executes the migration once. It is safe to call again after an
// interruption or after completion: each component's target revision is a
// deterministic function of the mapping and the original entries, so an
// already-written revision is recognized and skipped, and the registry
// switch is a no-op once the current generation already matches the mapping.
func (m *Migrator) Run(mapping Mapping) (Report, error) {
	rep := Report{}
	if m.Registry == nil || m.Evidence == nil {
		return rep, errors.New("migrate: registry and evidence stores are required")
	}
	now := time.Now().UTC
	if m.Now != nil {
		now = m.Now
	}
	reg, err := m.Registry.Load()
	if err != nil {
		return rep, fmt.Errorf("load current registry: %w", err)
	}
	if err := validateMapping(reg, mapping); err != nil {
		return rep, err
	}
	rep.RegistryGenerationBefore = reg.Generation
	if id, err := reg.Identity(); err == nil {
		rep.RegistryIdentityBefore = id
	}
	switched := registryMatchesMapping(reg, mapping)
	targetGeneration := reg.Generation
	if !switched {
		targetGeneration++
	}
	// Phase one: write the new evidence revisions. The registry still names
	// the old generation here, so old runs and old plans are untouched.
	for _, id := range reg.ActiveIDs() {
		crep, err := m.reconcileComponent(id, targetGeneration, mapping)
		rep.Components = append(rep.Components, crep)
		if err != nil {
			return rep, err
		}
	}
	// Phase two: switch the registry generation. Only after every component
	// carries v2 material at the target generation does the registry start
	// naming it.
	if !switched {
		next := source.Registry{Generation: targetGeneration, CreatedAt: now().UTC(), Barriers: canonicalBarriers(mapping.Barriers)}
		for _, c := range reg.Components {
			if !c.Retired {
				c.Format = source.CurrentFormat
			}
			next.Components = append(next.Components, c)
		}
		if err := m.Registry.Put(reg.Generation, next); err != nil {
			return rep, fmt.Errorf("switch registry to generation %d: %w", targetGeneration, err)
		}
		rep.RegistrySwitched = true
	}
	after, err := m.Registry.Load()
	if err != nil {
		return rep, fmt.Errorf("reload registry: %w", err)
	}
	rep.RegistryGenerationAfter = after.Generation
	if id, err := after.Identity(); err == nil {
		rep.RegistryIdentityAfter = id
	}
	rep.AlreadyMigrated = !rep.RegistrySwitched && allExisting(rep.Components)
	return rep, nil
}

// reconcileComponent brings one component's evidence to the target
// generation. The target revision content is recomputed from the original
// entries on every run, which is what makes resume safe: identical durable
// state is recognized by identity, and different content at the target
// generation is a conflict, never a silent new revision.
func (m *Migrator) reconcileComponent(id string, targetGeneration uint64, mapping Mapping) (ComponentReport, error) {
	crep := ComponentReport{Component: id, NewGeneration: targetGeneration}
	latest, err := m.Evidence.Latest(id)
	if err != nil {
		return crep, fmt.Errorf("component %s: load current evidence: %w", id, err)
	}
	if latest.Revoked {
		return crep, fmt.Errorf("component %s: latest revision %d is revoked (%s); resolve the revocation before migrating", id, latest.Revision, latest.RevokeReason)
	}
	crep.OldGeneration = latest.RegistryGeneration
	crep.OldRevision = latest.Revision
	if latest.RegistryGeneration != targetGeneration && latest.RegistryGeneration+1 != targetGeneration {
		return crep, fmt.Errorf("component %s: evidence generation %d is neither target generation %d nor its predecessor", id, latest.RegistryGeneration, targetGeneration)
	}
	collectedAt := mapping.CollectedAt
	if collectedAt.IsZero() {
		collectedAt = latest.CollectedAt
	}
	// A non-legacy revision already at the target generation is a previous
	// migration's output: compare, never rewrite. Anything else gets the
	// next revision.
	existing := latest.RegistryGeneration == targetGeneration && !latest.LegacyFormat()
	revision := latest.Revision + 1
	if existing {
		revision = latest.Revision
	}
	src := mapping.Components[id]
	target, err := evidence.CollectLocal(evidence.CollectRequest{
		ComponentID:        id,
		RegistryGeneration: targetGeneration,
		Revision:           revision,
		SnapshotPath:       src.Snapshot,
		SegmentPaths:       src.Segments,
		Format:             evidence.CurrentFormat,
		CollectedAt:        collectedAt,
	})
	if err != nil {
		return crep, fmt.Errorf("component %s: re-scan original entries: %w", id, err)
	}
	crep.Segments = len(target.Segments)
	crep.BarrierMarks = len(target.Barriers)
	fillVerified(&crep, target)
	identity, err := target.Identity()
	if err != nil {
		return crep, err
	}
	crep.EvidenceIdentity = identity
	if existing {
		got, err := latest.Identity()
		if err != nil {
			return crep, err
		}
		if got != identity {
			return crep, fmt.Errorf("component %s: revision %d at generation %d already exists with different content; the mapping or the original entries changed after a partial migration", id, latest.Revision, targetGeneration)
		}
		crep.Action = ActionExisting
		crep.NewRevision = latest.Revision
		return crep, nil
	}
	if latest.Snapshot.Digest != "" && latest.Snapshot.Digest != target.Snapshot.Digest {
		return crep, fmt.Errorf("component %s: snapshot digest declared by revision %d does not match the mapped original entry", id, latest.Revision)
	}
	fillDeclared(&crep, latest)
	if err := m.Evidence.Put(latest.Revision, target); err != nil {
		return crep, fmt.Errorf("component %s: write revision %d: %w", id, target.Revision, err)
	}
	crep.Action = ActionWritten
	crep.NewRevision = target.Revision
	crep.DroppedCoverage = droppedCoverage(crep)
	return crep, nil
}

// fillVerified records the coverage the re-scanned original entries actually
// substantiate.
func fillVerified(crep *ComponentReport, e evidence.ComponentEvidence) {
	crep.VerifiedThrough = e.Snapshot.At
	crep.VerifiedSeq = e.Snapshot.LastSeq
	for _, s := range e.Segments {
		if s.Through.After(crep.VerifiedThrough) {
			crep.VerifiedThrough = s.Through
		}
		if s.LastSeq > crep.VerifiedSeq {
			crep.VerifiedSeq = s.LastSeq
		}
	}
}

// fillDeclared records the coverage the previous revision claimed. A legacy
// v1 record stored its declared final sequence where the decoder places the
// snapshot's last sequence; the virtual tail's +1 is an artifact, not a
// declared sequence.
func fillDeclared(crep *ComponentReport, old evidence.ComponentEvidence) {
	through := old.Snapshot.At
	seq := old.Snapshot.LastSeq
	for _, s := range old.Segments {
		if s.Through.After(through) {
			through = s.Through
		}
		if !old.LegacyFormat() && s.LastSeq > seq {
			seq = s.LastSeq
		}
	}
	crep.DeclaredThrough = through
	crep.DeclaredSeq = seq
}

// droppedCoverage explains declared coverage the original entries could not
// substantiate. It is reported, never carried into the new revision.
func droppedCoverage(crep ComponentReport) string {
	if !crep.DeclaredThrough.After(crep.VerifiedThrough) && crep.DeclaredSeq <= crep.VerifiedSeq {
		return ""
	}
	return fmt.Sprintf("declared coverage through %s sequence %d exceeds the re-scanned original entries ending %s sequence %d; the unsubstantiated tail was not carried into the new revision",
		crep.DeclaredThrough.UTC().Format(time.RFC3339Nano), crep.DeclaredSeq,
		crep.VerifiedThrough.UTC().Format(time.RFC3339Nano), crep.VerifiedSeq)
}

func allExisting(components []ComponentReport) bool {
	if len(components) == 0 {
		return false
	}
	for _, c := range components {
		if c.Action != ActionExisting {
			return false
		}
	}
	return true
}

// validateMapping rejects an incomplete or inconsistent mapping before any
// write happens, so an interrupted run is only ever interrupted by IO, not
// by a mapping problem discovered halfway.
func validateMapping(reg source.Registry, mapping Mapping) error {
	active := reg.ActiveIDs()
	if len(active) == 0 {
		return errors.New("registry has no active components to migrate")
	}
	for _, id := range active {
		src, ok := mapping.Components[id]
		if !ok {
			return fmt.Errorf("mapping lacks original entries for active component %s", id)
		}
		if strings.TrimSpace(src.Snapshot) == "" {
			return fmt.Errorf("mapping for component %s has no snapshot entry", id)
		}
	}
	for id := range mapping.Components {
		c, ok := reg.Component(id)
		if !ok {
			return fmt.Errorf("mapping references unknown component %s", id)
		}
		if c.Retired {
			return fmt.Errorf("mapping references retired component %s", id)
		}
	}
	seen := map[string]bool{}
	for _, b := range mapping.Barriers {
		if b.ID == "" || seen[b.ID] {
			return fmt.Errorf("barrier id is empty or duplicated: %q", b.ID)
		}
		seen[b.ID] = true
		if len(b.Components) < 2 {
			return fmt.Errorf("barrier %s needs at least two components", b.ID)
		}
		members := map[string]bool{}
		for _, id := range b.Components {
			c, ok := reg.Component(id)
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

// registryMatchesMapping reports whether the current registry already is the
// migration target: barrier membership equal to the mapping and every active
// component re-registered at the current format.
func registryMatchesMapping(reg source.Registry, mapping Mapping) bool {
	for _, c := range reg.Components {
		if !c.Retired && c.Format != source.CurrentFormat {
			return false
		}
	}
	return sameBarrierSet(reg.Barriers, mapping.Barriers)
}

func sameBarrierSet(a, b []source.Barrier) bool {
	norm := func(in []source.Barrier) map[string][]string {
		out := map[string][]string{}
		for _, x := range in {
			members := append([]string(nil), x.Components...)
			sort.Strings(members)
			out[x.ID] = members
		}
		return out
	}
	aa, bb := norm(a), norm(b)
	if len(aa) != len(bb) {
		return false
	}
	for id, members := range aa {
		other, ok := bb[id]
		if !ok || !equalStrings(members, other) {
			return false
		}
	}
	return true
}

func canonicalBarriers(in []source.Barrier) []source.Barrier {
	out := make([]source.Barrier, 0, len(in))
	for _, b := range in {
		members := append([]string(nil), b.Components...)
		sort.Strings(members)
		out = append(out, source.Barrier{ID: b.ID, Components: members})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
