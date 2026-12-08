package migrate_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"restoreclock/evidence"
	"restoreclock/migrate"
	"restoreclock/planner"
	"restoreclock/readback"
	"restoreclock/restore"
	"restoreclock/source"
	"restoreclock/verify"
)

var (
	t0 = time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	t1 = t0.Add(time.Minute)
	t2 = t1.Add(time.Minute)
	t3 = t2.Add(time.Minute)
)

type fixedClock struct{ t time.Time }

func (c fixedClock) Now() time.Time { return c.t }

var componentKinds = map[string]string{"accounts": "account", "ledger": "ledger", "catalog": "catalog"}

func recordFor(kind string, seq uint64, at time.Time, tx string) map[string]any {
	rec := map[string]any{"op": "put", "seq": seq, "at": at.UTC().Format(time.RFC3339Nano), "tx": tx, "barrier": "business"}
	switch kind {
	case "account":
		rec["type"] = "account"
		rec["key"] = "a1"
		rec["id"] = "a1"
		rec["balance"] = map[uint64]int64{1: 100, 2: 130, 3: 120}[seq]
	case "ledger":
		rec["type"] = "ledger"
		rec["key"] = fmt.Sprintf("e%d", seq)
		rec["id"] = fmt.Sprintf("e%d", seq)
		rec["account_id"] = "a1"
		rec["delta"] = map[uint64]int64{1: 100, 2: 30, 3: -10}[seq]
	case "catalog":
		rec["type"] = "catalog"
		rec["key"] = "c1"
		rec["id"] = "c1"
		rec["owner_id"] = "a1"
		rec["version"] = int64(seq)
	}
	return rec
}

func writeRecords(t *testing.T, path string, records ...map[string]any) string {
	t.Helper()
	var b []byte
	for _, r := range records {
		line, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		b = append(b, line...)
		b = append(b, '\n')
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
	return evidence.DigestBytes(b)
}

// seedPayloads writes the original entries: one snapshot and two segments
// per component, with real sequence/timestamp/barrier record headers.
func seedPayloads(t *testing.T, dir string) (map[string]string, map[string][]string, map[string]string) {
	t.Helper()
	snaps := map[string]string{}
	segs := map[string][]string{}
	digests := map[string]string{}
	for id, kind := range componentKinds {
		snap := filepath.Join(dir, id+"-snapshot.ndjson")
		digests[id] = writeRecords(t, snap, recordFor(kind, 1, t0, "seed"))
		s1 := filepath.Join(dir, id+"-seg1.ndjson")
		writeRecords(t, s1, recordFor(kind, 2, t1, "tx1"))
		s2 := filepath.Join(dir, id+"-seg2.ndjson")
		writeRecords(t, s2, recordFor(kind, 3, t2, "tx2"))
		snaps[id] = snap
		segs[id] = []string{s1, s2}
	}
	return snaps, segs, digests
}

func seedV1Registry(t *testing.T, path string) {
	t.Helper()
	reg := source.Registry{Generation: 1, CreatedAt: t0, Components: []source.Component{
		{ID: "accounts", Kind: "accounts", Format: 1, Required: true},
		{ID: "ledger", Kind: "ledger", Format: 1, Required: true, Dependencies: []string{"accounts"}},
		{ID: "catalog", Kind: "catalog", Format: 1, Required: true, Dependencies: []string{"ledger"}},
	}}
	b, err := source.EncodeLegacyV1(reg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func seedV1Evidence(t *testing.T, root, id, snapPath, snapDigest string, through time.Time, seq uint64) {
	t.Helper()
	v := evidence.LegacyV1{Format: 1, Component: id, Generation: 1, Revision: 1, SnapshotID: id + "-s0",
		SnapshotAt: t0.UTC().Format(time.RFC3339Nano), Path: snapPath, SHA256: snapDigest,
		Through: through.UTC().Format(time.RFC3339Nano), Sequence: seq}
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "evidence", id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("%020d.json", 1)), append(b, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}

func seedV1World(t *testing.T, root string, snaps map[string]string, digests map[string]string, declaredThrough time.Time, declaredSeq uint64) {
	t.Helper()
	seedV1Registry(t, filepath.Join(root, "registry.json"))
	for id := range componentKinds {
		seedV1Evidence(t, root, id, snaps[id], digests[id], declaredThrough, declaredSeq)
	}
}

func mappingFor(snaps map[string]string, segs map[string][]string) migrate.Mapping {
	components := map[string]migrate.ComponentSource{}
	for id := range componentKinds {
		components[id] = migrate.ComponentSource{Snapshot: snaps[id], Segments: segs[id]}
	}
	return migrate.Mapping{
		Barriers:   []source.Barrier{{ID: "business", Components: []string{"accounts", "ledger", "catalog"}}},
		Components: components,
	}
}

func newMigrator(root string, now time.Time) *migrate.Migrator {
	return &migrate.Migrator{
		Registry: source.NewStore(filepath.Join(root, "registry.json")),
		Evidence: evidence.NewStore(filepath.Join(root, "evidence")),
		Now:      func() time.Time { return now },
	}
}

func loadRegistry(t *testing.T, root string) source.Registry {
	t.Helper()
	reg, err := source.NewStore(filepath.Join(root, "registry.json")).Load()
	if err != nil {
		t.Fatal(err)
	}
	return reg
}

func loadEvidence(t *testing.T, root string, ids []string) map[string]evidence.ComponentEvidence {
	t.Helper()
	all, err := evidence.NewStore(filepath.Join(root, "evidence")).LatestAll(ids)
	if err != nil {
		t.Fatal(err)
	}
	return all
}

// The v1 world loads, but new plans refuse its declared-only coverage.
func TestUnmigratedWorldIsReadableButNotPlannable(t *testing.T) {
	root := t.TempDir()
	snaps, _, digests := seedPayloads(t, filepath.Join(root, "payloads"))
	seedV1World(t, root, snaps, digests, t2, 3)

	reg := loadRegistry(t, root)
	if reg.Generation != 1 || len(reg.Barriers) != 0 {
		t.Fatalf("registry=%+v", reg)
	}
	all := loadEvidence(t, root, reg.ActiveIDs())
	if len(all) != 3 {
		t.Fatalf("evidence=%d components", len(all))
	}
	_, err := planner.New(fixedClock{t3}).Build(reg, all)
	var noCut *planner.NoCommonCut
	if !errors.As(err, &noCut) {
		t.Fatalf("err=%v", err)
	}
	found := map[string]bool{}
	for _, r := range noCut.Reasons {
		if r.Code == "legacy_evidence" {
			found[r.Component] = true
		}
	}
	if len(found) != 3 {
		t.Fatalf("reasons=%+v", noCut.Reasons)
	}
}

// The migration produces v2 material with real boundaries and barrier
// membership, and the result runs the full plan-restore-verify pipeline.
func TestMigrationProducesPlannableV2Material(t *testing.T) {
	root := t.TempDir()
	snaps, segs, digests := seedPayloads(t, filepath.Join(root, "payloads"))
	seedV1World(t, root, snaps, digests, t2, 3)

	report, err := newMigrator(root, t3).Run(mappingFor(snaps, segs))
	if err != nil {
		t.Fatal(err)
	}
	if !report.RegistrySwitched || report.AlreadyMigrated {
		t.Fatalf("report=%+v", report)
	}
	if report.RegistryGenerationBefore != 1 || report.RegistryGenerationAfter != 2 {
		t.Fatalf("generations=%d->%d", report.RegistryGenerationBefore, report.RegistryGenerationAfter)
	}
	if len(report.Components) != 3 {
		t.Fatalf("components=%+v", report.Components)
	}
	for _, c := range report.Components {
		if c.Action != migrate.ActionWritten || c.OldRevision != 1 || c.NewRevision != 2 || c.NewGeneration != 2 {
			t.Fatalf("component=%+v", c)
		}
		if c.Segments != 2 || c.BarrierMarks != 3 {
			t.Fatalf("component=%+v", c)
		}
		if c.DroppedCoverage != "" {
			t.Fatalf("honest declaration must not drop coverage: %+v", c)
		}
		if !c.VerifiedThrough.Equal(t2) || c.VerifiedSeq != 3 {
			t.Fatalf("component=%+v", c)
		}
	}

	reg := loadRegistry(t, root)
	if reg.Generation != 2 || len(reg.Barriers) != 1 {
		t.Fatalf("registry=%+v", reg)
	}
	for _, c := range reg.Components {
		if c.Format != source.CurrentFormat {
			t.Fatalf("component %s format=%d", c.ID, c.Format)
		}
	}
	all := loadEvidence(t, root, reg.ActiveIDs())
	for id, e := range all {
		if e.Revision != 2 || e.RegistryGeneration != 2 || e.LegacyFormat() {
			t.Fatalf("%s=%+v", id, e)
		}
		if len(e.Segments) != 2 || e.Segments[0].FirstSeq != 2 || e.Segments[0].LastSeq != 2 ||
			e.Segments[1].FirstSeq != 3 || e.Segments[1].LastSeq != 3 {
			t.Fatalf("%s segments=%+v", id, e.Segments)
		}
		if !e.Segments[0].Through.Equal(t1) || !e.Segments[1].Through.Equal(t2) {
			t.Fatalf("%s segments=%+v", id, e.Segments)
		}
		if len(e.Barriers) != 3 {
			t.Fatalf("%s barriers=%+v", id, e.Barriers)
		}
	}
	// History is additive: the v1 revision file remains on disk.
	if _, err := os.Stat(filepath.Join(root, "evidence", "accounts", fmt.Sprintf("%020d.json", 1))); err != nil {
		t.Fatal(err)
	}

	plan, err := planner.New(fixedClock{t3}).Build(reg, all)
	if err != nil {
		t.Fatal(err)
	}
	if !plan.Cut.Equal(t2) {
		t.Fatalf("cut=%s", plan.Cut)
	}
	engine := restore.New(restore.NewJournal(filepath.Join(root, "runs")), nil, fixedClock{t3})
	run, err := engine.Start(context.Background(), "post-migration", plan)
	if err != nil || run.Status != restore.Restored {
		t.Fatalf("run=%+v err=%v", run, err)
	}
	view, err := readback.New(fixedClock{t3}).Read(run, plan)
	if err != nil {
		t.Fatal(err)
	}
	if view.Accounts["a1"].Balance != 120 {
		t.Fatalf("balance=%d", view.Accounts["a1"].Balance)
	}
	vrep, err := verify.New(fixedClock{t3}).Verify(reg, plan, run, view)
	if err != nil || !vrep.Passed {
		t.Fatalf("report=%+v err=%v", vrep, err)
	}
}

// An interrupted migration resumes from durable state and converges to
// exactly the state an uninterrupted run produces.
func TestMigrationResumesAfterInterruption(t *testing.T) {
	base := t.TempDir()
	snaps, segs, digests := seedPayloads(t, filepath.Join(base, "payloads"))

	worldA := filepath.Join(base, "worldA")
	seedV1World(t, worldA, snaps, digests, t2, 3)
	repA, err := newMigrator(worldA, t3).Run(mappingFor(snaps, segs))
	if err != nil {
		t.Fatal(err)
	}

	worldB := filepath.Join(base, "worldB")
	seedV1World(t, worldB, snaps, digests, t2, 3)
	broken := mappingFor(snaps, segs)
	cat := broken.Components["catalog"]
	cat.Segments = []string{cat.Segments[0], filepath.Join(base, "payloads", "missing.ndjson")}
	broken.Components["catalog"] = cat
	if _, err := newMigrator(worldB, t3).Run(broken); err == nil {
		t.Fatal("expected interruption error")
	}
	// Partial state: accounts written, catalog and ledger untouched, the
	// registry not switched.
	storeB := evidence.NewStore(filepath.Join(worldB, "evidence"))
	acc, err := storeB.Latest("accounts")
	if err != nil || acc.Revision != 2 || acc.RegistryGeneration != 2 {
		t.Fatalf("accounts=%+v err=%v", acc, err)
	}
	led, err := storeB.Latest("ledger")
	if err != nil || led.Revision != 1 || !led.LegacyFormat() {
		t.Fatalf("ledger=%+v err=%v", led, err)
	}
	if reg := loadRegistry(t, worldB); reg.Generation != 1 {
		t.Fatalf("registry=%+v", reg)
	}

	repB, err := newMigrator(worldB, t3).Run(mappingFor(snaps, segs))
	if err != nil {
		t.Fatal(err)
	}
	if !repB.RegistrySwitched {
		t.Fatal("resume must perform the switch")
	}
	for _, c := range repB.Components {
		if c.Component == "accounts" {
			if c.Action != migrate.ActionExisting || c.NewRevision != 2 {
				t.Fatalf("accounts rewritten on resume: %+v", c)
			}
		} else if c.Action != migrate.ActionWritten || c.NewRevision != 2 {
			t.Fatalf("%s=%+v", c.Component, c)
		}
	}
	// The resumed world converges to the uninterrupted one.
	if repB.RegistryIdentityAfter != repA.RegistryIdentityAfter {
		t.Fatalf("registry identities differ: %s vs %s", repB.RegistryIdentityAfter, repA.RegistryIdentityAfter)
	}
	idsA := map[string]string{}
	for _, c := range repA.Components {
		idsA[c.Component] = c.EvidenceIdentity
	}
	for _, c := range repB.Components {
		if idsA[c.Component] != c.EvidenceIdentity {
			t.Fatalf("%s evidence identities differ", c.Component)
		}
	}

	// A third run is a no-op.
	repC, err := newMigrator(worldB, t3).Run(mappingFor(snaps, segs))
	if err != nil {
		t.Fatal(err)
	}
	if !repC.AlreadyMigrated || repC.RegistrySwitched {
		t.Fatalf("third run=%+v", repC)
	}
	for _, c := range repC.Components {
		if c.Action != migrate.ActionExisting {
			t.Fatalf("third run wrote: %+v", c)
		}
	}
	if reg := loadRegistry(t, worldB); reg.Generation != 2 {
		t.Fatal("registry advanced past the target generation")
	}
	if latest, err := storeB.Latest("accounts"); err != nil || latest.Revision != 2 {
		t.Fatal("evidence advanced past the target revision")
	}
}

// Declared coverage the original entries cannot substantiate is dropped and
// reported, and new plans cannot select it.
func TestMigrationDropsUnsubstantiatedDeclaredCoverage(t *testing.T) {
	root := t.TempDir()
	snaps, segs, digests := seedPayloads(t, filepath.Join(root, "payloads"))
	declared := t2.Add(3 * time.Minute)
	seedV1World(t, root, snaps, digests, declared, 10)

	report, err := newMigrator(root, t3).Run(mappingFor(snaps, segs))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range report.Components {
		if c.DroppedCoverage == "" {
			t.Fatalf("expected dropped coverage note: %+v", c)
		}
		if c.DeclaredSeq != 10 || !c.DeclaredThrough.Equal(declared) {
			t.Fatalf("declared=%+v", c)
		}
		if c.VerifiedSeq != 3 || !c.VerifiedThrough.Equal(t2) {
			t.Fatalf("verified=%+v", c)
		}
	}
	reg := loadRegistry(t, root)
	all := loadEvidence(t, root, reg.ActiveIDs())
	for id, e := range all {
		times := e.CoverageTimes()
		if !times[len(times)-1].Equal(t2) {
			t.Fatalf("%s claims coverage past the re-scanned entries: %v", id, times)
		}
	}
	plan, err := planner.New(fixedClock{t3}).Build(reg, all)
	if err != nil {
		t.Fatal(err)
	}
	if !plan.Cut.Equal(t2) {
		t.Fatalf("cut=%s must not reach the dropped tail", plan.Cut)
	}
}

// Changing the original entries (or the mapping) after a migration is a
// conflict, never a silently stacked revision.
func TestMigrationDetectsChangedOriginalEntries(t *testing.T) {
	root := t.TempDir()
	snaps, segs, digests := seedPayloads(t, filepath.Join(root, "payloads"))
	seedV1World(t, root, snaps, digests, t2, 3)
	if _, err := newMigrator(root, t3).Run(mappingFor(snaps, segs)); err != nil {
		t.Fatal(err)
	}
	altered := recordFor("account", 2, t1, "tx1")
	altered["balance"] = int64(999)
	writeRecords(t, segs["accounts"][0], altered)

	_, err := newMigrator(root, t3).Run(mappingFor(snaps, segs))
	if err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("err=%v", err)
	}
	latest, err := evidence.NewStore(filepath.Join(root, "evidence")).Latest("accounts")
	if err != nil || latest.Revision != 2 {
		t.Fatalf("conflict stacked a new revision: %+v", latest)
	}
}

// A v1-declared snapshot digest that does not match the mapped original
// entry stops the migration before any write.
func TestMigrationRejectsSnapshotDigestMismatch(t *testing.T) {
	root := t.TempDir()
	snaps, segs, digests := seedPayloads(t, filepath.Join(root, "payloads"))
	seedV1Registry(t, filepath.Join(root, "registry.json"))
	for id := range componentKinds {
		digest := digests[id]
		if id == "accounts" {
			digest = strings.Repeat("0", 64)
		}
		seedV1Evidence(t, root, id, snaps[id], digest, t2, 3)
	}
	_, err := newMigrator(root, t3).Run(mappingFor(snaps, segs))
	if err == nil || !strings.Contains(err.Error(), "does not match") {
		t.Fatalf("err=%v", err)
	}
	if reg := loadRegistry(t, root); reg.Generation != 1 {
		t.Fatal("registry switched despite the mismatch")
	}
}

// The mapping is validated before any write.
func TestMappingValidation(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*migrate.Mapping)
		want   string
	}{
		{"missing component", func(m *migrate.Mapping) { delete(m.Components, "catalog") }, "lacks original entries"},
		{"unknown component", func(m *migrate.Mapping) { m.Components["mystery"] = m.Components["catalog"] }, "unknown component"},
		{"barrier unknown member", func(m *migrate.Mapping) { m.Barriers[0].Components = []string{"accounts", "mystery"} }, "inactive component"},
		{"barrier too small", func(m *migrate.Mapping) { m.Barriers[0].Components = []string{"accounts"} }, "at least two"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			snaps, segs, digests := seedPayloads(t, filepath.Join(root, "payloads"))
			seedV1World(t, root, snaps, digests, t2, 3)
			mapping := mappingFor(snaps, segs)
			tc.mutate(&mapping)
			_, err := newMigrator(root, t3).Run(mapping)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err=%v want %q", err, tc.want)
			}
			if reg := loadRegistry(t, root); reg.Generation != 1 {
				t.Fatal("registry switched despite invalid mapping")
			}
			latest, err := evidence.NewStore(filepath.Join(root, "evidence")).Latest("accounts")
			if err != nil || latest.Revision != 1 {
				t.Fatal("evidence written despite invalid mapping")
			}
		})
	}
}

// Runs created before the migration keep their identities: their plans,
// journals and readback are untouched, and they still verify afterwards.
func TestOldRunsKeepTheirIdentityAcrossMigration(t *testing.T) {
	root := t.TempDir()
	snaps, segs, _ := seedPayloads(t, filepath.Join(root, "payloads"))
	regStore := source.NewStore(filepath.Join(root, "registry.json"))
	evStore := evidence.NewStore(filepath.Join(root, "evidence"))
	clock := fixedClock{t1}

	reg := source.Registry{Generation: 1, CreatedAt: t0, Components: []source.Component{
		{ID: "accounts", Kind: "accounts", Format: 2, Required: true},
		{ID: "ledger", Kind: "ledger", Format: 2, Required: true, Dependencies: []string{"accounts"}},
		{ID: "catalog", Kind: "catalog", Format: 2, Required: true, Dependencies: []string{"ledger"}},
	}}
	if err := regStore.Put(0, reg); err != nil {
		t.Fatal(err)
	}
	for _, id := range reg.ActiveIDs() {
		e, err := evidence.CollectLocal(evidence.CollectRequest{ComponentID: id, RegistryGeneration: 1, Revision: 1,
			SnapshotPath: snaps[id], SegmentPaths: segs[id], Format: 2, CollectedAt: t0})
		if err != nil {
			t.Fatal(err)
		}
		if err := evStore.Put(0, e); err != nil {
			t.Fatal(err)
		}
	}
	all, err := evStore.LatestAll(reg.ActiveIDs())
	if err != nil {
		t.Fatal(err)
	}
	plan, err := planner.New(clock).Build(reg, all)
	if err != nil {
		t.Fatal(err)
	}
	plans := planner.Store{Root: filepath.Join(root, "plans")}
	if err := plans.Put(plan); err != nil {
		t.Fatal(err)
	}
	engine := restore.New(restore.NewJournal(filepath.Join(root, "runs")), nil, clock)
	run, err := engine.Start(context.Background(), "run-v1", plan)
	if err != nil || run.Status != restore.Restored {
		t.Fatalf("run=%+v err=%v", run, err)
	}

	report, err := newMigrator(root, t3).Run(mappingFor(snaps, segs))
	if err != nil {
		t.Fatal(err)
	}
	if !report.RegistrySwitched || report.RegistryGenerationAfter != 2 {
		t.Fatalf("report=%+v", report)
	}

	// The old plan and run still resolve under their original identities.
	oldPlan, err := plans.Get(plan.ID)
	if err != nil || !oldPlan.Cut.Equal(plan.Cut) {
		t.Fatalf("old plan lost: %+v err=%v", oldPlan, err)
	}
	run, err = engine.Resume(context.Background(), "run-v1", oldPlan)
	if err != nil || run.Status != restore.Restored {
		t.Fatalf("resume=%+v err=%v", run, err)
	}
	view, err := readback.New(clock).Read(run, oldPlan)
	if err != nil || view.Accounts["a1"].Balance != 120 {
		t.Fatalf("view=%+v err=%v", view, err)
	}
	if _, err := os.Stat(filepath.Join(root, "evidence", "accounts", fmt.Sprintf("%020d.json", 1))); err != nil {
		t.Fatal("old evidence revision removed")
	}
	newReg := loadRegistry(t, root)
	vrep, err := verify.New(clock).Verify(newReg, oldPlan, run, view)
	if err != nil || !vrep.Passed {
		t.Fatalf("old run no longer verifies: %+v err=%v", vrep, err)
	}

	// New plans are built from the migrated material under a new identity.
	all2, err := evStore.LatestAll(newReg.ActiveIDs())
	if err != nil {
		t.Fatal(err)
	}
	plan2, err := planner.New(clock).Build(newReg, all2)
	if err != nil {
		t.Fatal(err)
	}
	if plan2.ID == plan.ID {
		t.Fatal("plan identity did not change across the migration")
	}
}
