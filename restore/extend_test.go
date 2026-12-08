package restore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"restoreclock/evidence"
	"restoreclock/planner"
	"restoreclock/source"
)

type extClock struct{ t time.Time }

func (c *extClock) Now() time.Time {
	c.t = c.t.Add(time.Millisecond)
	return c.t
}

// extFixture builds one snapshot plus five single-record segments per
// component. The base cut covers the snapshot and the first two segments
// (seqs 1..3); extension plans add segments 3..5 (seqs 4..6).
func extFixture(t *testing.T, root string) (source.Registry, map[string]evidence.ComponentEvidence, time.Time, time.Time) {
	t.Helper()
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	reg := source.Registry{Generation: 1, CreatedAt: t0, Components: []source.Component{
		{ID: "accounts", Kind: "accounts", Format: 2, Required: true},
		{ID: "ledger", Kind: "ledger", Format: 2, Required: true, Dependencies: []string{"accounts"}},
		{ID: "catalog", Kind: "catalog", Format: 2, Required: true, Dependencies: []string{"ledger"}},
	}, Barriers: []source.Barrier{{ID: "business", Components: []string{"accounts", "ledger", "catalog"}}}}
	all := map[string]evidence.ComponentEvidence{}
	for _, id := range reg.ActiveIDs() {
		snapPath := filepath.Join(root, "payloads", id+"-snapshot.ndjson")
		writeLine(t, snapPath, extLine(id, 1, t0, "seed"))
		segPaths := make([]string, 0, 5)
		for seq := 2; seq <= 6; seq++ {
			p := filepath.Join(root, "payloads", id+"-seg"+itoa(seq)+".ndjson")
			writeLine(t, p, extLine(id, seq, t0.Add(time.Duration(seq-1)*time.Minute), "tx"+itoa(seq-1)))
			segPaths = append(segPaths, p)
		}
		e, err := evidence.CollectLocal(evidence.CollectRequest{
			ComponentID: id, RegistryGeneration: 1, Revision: 1,
			SnapshotPath: snapPath, SegmentPaths: segPaths, Format: 2, CollectedAt: t0.Add(6 * time.Minute),
		})
		if err != nil {
			t.Fatalf("collect %s: %v", id, err)
		}
		all[id] = e
	}
	return reg, all, t0.Add(2 * time.Minute), t0.Add(5 * time.Minute)
}

func extLine(component string, seq int, at time.Time, tx string) string {
	switch component {
	case "accounts":
		return `{"type":"account","op":"put","key":"a1","id":"a1","seq":` + itoa(seq) + `,"at":"` + at.Format(time.RFC3339Nano) + `","tx":"` + tx + `","barrier":"business","balance":` + itoa(100+seq*10) + `}`
	case "ledger":
		return `{"type":"ledger","op":"put","key":"e` + itoa(seq) + `","id":"e` + itoa(seq) + `","account_id":"a1","seq":` + itoa(seq) + `,"at":"` + at.Format(time.RFC3339Nano) + `","tx":"` + tx + `","barrier":"business","delta":10}`
	default:
		return `{"type":"catalog","op":"put","key":"c1","id":"c1","owner_id":"a1","seq":` + itoa(seq) + `,"at":"` + at.Format(time.RFC3339Nano) + `","tx":"` + tx + `","barrier":"business","version":` + itoa(seq) + `}`
	}
}

func writeLine(t *testing.T, path, line string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(line+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

// planThrough builds a plan whose common cut is the segment boundary at the
// given time. All components share identical boundary times, so the planner
// selects exactly that cut.
func planThrough(t *testing.T, clock planner.Clock, reg source.Registry, all map[string]evidence.ComponentEvidence, cut time.Time) planner.Plan {
	t.Helper()
	trimmed := map[string]evidence.ComponentEvidence{}
	for id, e := range all {
		sel, err := e.SelectThrough(cut)
		if err != nil {
			t.Fatalf("select %s: %v", id, err)
		}
		e2 := e
		e2.Segments = append([]evidence.Segment(nil), sel.Segments...)
		trimmed[id] = e2
	}
	p, err := planner.New(clock).Build(reg, trimmed)
	if err != nil {
		t.Fatalf("build plan: %v", err)
	}
	return p
}

func restoreAndVerify(t *testing.T, ctx context.Context, engine *Engine, clock *extClock, runID string, p planner.Plan) Run {
	t.Helper()
	run, err := engine.Start(ctx, runID, p)
	if err != nil {
		t.Fatalf("start %s: %v", runID, err)
	}
	if run.Status != Restored {
		t.Fatalf("status=%s failure=%s", run.Status, run.Failure)
	}
	run, err = engine.MarkVerified(run.ID, "verify-"+runID)
	if err != nil {
		t.Fatal(err)
	}
	return run
}

func TestExtensionMatchesFullReplay(t *testing.T) {
	root := t.TempDir()
	reg, all, baseCut, laterCut := extFixture(t, root)
	clock := &extClock{t: laterCut}
	journal := NewJournal(filepath.Join(root, "runs"))
	engine := New(journal, NoFaults{}, clock)
	ctx := context.Background()

	basePlan := planThrough(t, clock, reg, all, baseCut)
	baseRun := restoreAndVerify(t, ctx, engine, clock, "base", basePlan)

	nextPlan := planThrough(t, clock, reg, all, laterCut)
	extRun, err := engine.Extend(ctx, "extend-1", basePlan, nextPlan, baseRun)
	if err != nil {
		t.Fatalf("extend: %v", err)
	}
	if extRun.Status != Restored || extRun.BaseRunID != baseRun.ID {
		t.Fatalf("extension run=%+v", extRun)
	}
	if _, err = engine.MarkVerified(extRun.ID, "verify-extend-1"); err != nil {
		t.Fatal(err)
	}

	// Independent oracle: a brand-new full replay from the original snapshot
	// through the new cut, in a separate journal root.
	fullJournal := NewJournal(filepath.Join(root, "full-runs"))
	fullRun, err := New(fullJournal, NoFaults{}, &extClock{t: laterCut}).Start(ctx, "full", nextPlan)
	if err != nil {
		t.Fatalf("full replay: %v", err)
	}
	for _, id := range reg.ActiveIDs() {
		extBytes, err := os.ReadFile(filepath.Join(extRun.Root, "components", id+".ndjson"))
		if err != nil {
			t.Fatal(err)
		}
		fullBytes, err := os.ReadFile(filepath.Join(fullRun.Root, "components", id+".ndjson"))
		if err != nil {
			t.Fatal(err)
		}
		if string(extBytes) != string(fullBytes) {
			t.Fatalf("component %s extension output is not byte-identical to full replay", id)
		}
		if extRun.Progress[id].Rows != fullRun.Progress[id].Rows {
			t.Fatalf("component %s rows differ: ext=%d full=%d", id, extRun.Progress[id].Rows, fullRun.Progress[id].Rows)
		}
	}
	// The base run and its output must remain untouched.
	reloadedBase, err := journal.Load(baseRun.ID)
	if err != nil {
		t.Fatal(err)
	}
	if reloadedBase.Status != Verified || len(reloadedBase.Progress) != 3 {
		t.Fatalf("base run mutated: %+v", reloadedBase)
	}
}

func TestExtensionRetryIsIdempotent(t *testing.T) {
	root := t.TempDir()
	reg, all, baseCut, laterCut := extFixture(t, root)
	clock := &extClock{t: laterCut}
	journal := NewJournal(filepath.Join(root, "runs"))
	engine := New(journal, NoFaults{}, clock)
	ctx := context.Background()
	basePlan := planThrough(t, clock, reg, all, baseCut)
	baseRun := restoreAndVerify(t, ctx, engine, clock, "base", basePlan)
	nextPlan := planThrough(t, clock, reg, all, laterCut)

	fired := false
	engine.Faults = FuncInjector(func(ctx context.Context, p FaultPoint, component string) error {
		if p == AfterPublish && component == "catalog" && !fired {
			fired = true
			return errors.New("simulated process loss")
		}
		return nil
	})
	extRun, err := engine.Extend(ctx, "extend-retry", basePlan, nextPlan, baseRun)
	if err == nil || extRun.Status != Failed {
		t.Fatalf("expected failed extension, run=%+v err=%v", extRun, err)
	}
	// catalog published but never committed; the base result still stands.
	if _, ok := extRun.Progress["catalog"]; ok {
		t.Fatal("catalog progress committed despite fault")
	}
	engine.Faults = NoFaults{}
	resumed, err := engine.ResumeExtension(ctx, "extend-retry", basePlan, nextPlan)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if resumed.Status != Restored {
		t.Fatalf("status=%s", resumed.Status)
	}
	// No duplicated records: catalog has exactly one row per key through seq 6.
	b, err := os.ReadFile(filepath.Join(resumed.Root, "components", "catalog.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	rows := 0
	for i := 0; i < len(b); i++ {
		if b[i] == '\n' {
			rows++
		}
	}
	if resumed.Progress["catalog"].Rows != 1 || rows != 1 {
		t.Fatalf("catalog rows=%d progress=%d", rows, resumed.Progress["catalog"].Rows)
	}
}

func TestExtensionRejectsLogGap(t *testing.T) {
	root := t.TempDir()
	reg, all, baseCut, laterCut := extFixture(t, root)
	clock := &extClock{t: laterCut}
	journal := NewJournal(filepath.Join(root, "runs"))
	engine := New(journal, NoFaults{}, clock)
	ctx := context.Background()
	basePlan := planThrough(t, clock, reg, all, baseCut)
	baseRun := restoreAndVerify(t, ctx, engine, clock, "base", basePlan)

	// Drop the segment carrying seq 4 from the accounts *plan selection*;
	// the underlying evidence stays valid, but the two plans no longer share a
	// continuous chain directly after the base cut (last seq 3).
	gappedPlan := planThrough(t, clock, reg, all, laterCut)
	sel := gappedPlan.Selections["accounts"]
	var kept []evidence.Segment
	for _, s := range sel.Segments {
		if s.FirstSeq != 4 {
			kept = append(kept, s)
		}
	}
	sel.Segments = kept
	gappedPlan.Selections["accounts"] = sel
	_, err := engine.Extend(ctx, "gap", basePlan, gappedPlan, baseRun)
	if !errors.Is(err, ErrExtensionRejected) {
		t.Fatalf("got %v, want ErrExtensionRejected", err)
	}
	if _, statErr := os.Stat(filepath.Join(root, "runs", "gap")); !os.IsNotExist(statErr) {
		t.Fatal("extension run directory created despite preflight rejection")
	}
}

func TestExtensionRejectsSourceAndBarrierChanges(t *testing.T) {
	root := t.TempDir()
	reg, all, baseCut, laterCut := extFixture(t, root)
	clock := &extClock{t: laterCut}
	journal := NewJournal(filepath.Join(root, "runs"))
	engine := New(journal, NoFaults{}, clock)
	ctx := context.Background()
	basePlan := planThrough(t, clock, reg, all, baseCut)
	baseRun := restoreAndVerify(t, ctx, engine, clock, "base", basePlan)
	nextPlan := planThrough(t, clock, reg, all, laterCut)

	// Registry generation bump: source changed.
	gen2 := nextPlan
	gen2.RegistryGeneration = 2
	if _, err := engine.Extend(ctx, "gen2", basePlan, gen2, baseRun); !errors.Is(err, ErrExtensionRejected) {
		t.Fatalf("generation change: got %v", err)
	}

	// Same generation but a different registry identity (barrier membership
	// change is covered by the identity hash).
	reg2 := reg
	reg2.Barriers = append([]source.Barrier(nil), reg.Barriers...)
	reg2.Barriers[0].Components = []string{"accounts", "ledger"}
	identity, err := reg2.Identity()
	if err != nil {
		t.Fatal(err)
	}
	barrierPlan := nextPlan
	barrierPlan.RegistryIdentity = identity
	if _, err := engine.Extend(ctx, "barrier", basePlan, barrierPlan, baseRun); !errors.Is(err, ErrExtensionRejected) {
		t.Fatalf("barrier change: got %v", err)
	}
}

func TestExtensionRejectsTamperedBaseOutput(t *testing.T) {
	root := t.TempDir()
	reg, all, baseCut, laterCut := extFixture(t, root)
	clock := &extClock{t: laterCut}
	journal := NewJournal(filepath.Join(root, "runs"))
	engine := New(journal, NoFaults{}, clock)
	ctx := context.Background()
	basePlan := planThrough(t, clock, reg, all, baseCut)
	baseRun := restoreAndVerify(t, ctx, engine, clock, "base", basePlan)
	nextPlan := planThrough(t, clock, reg, all, laterCut)

	path := filepath.Join(baseRun.Root, "components", "ledger.ndjson")
	if err := os.WriteFile(path, []byte("tampered\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Extend(ctx, "tampered", basePlan, nextPlan, baseRun); !errors.Is(err, ErrExtensionRejected) {
		t.Fatalf("got %v, want ErrExtensionRejected", err)
	}
}

func TestExtensionRequiresVerifiedBase(t *testing.T) {
	root := t.TempDir()
	reg, all, baseCut, laterCut := extFixture(t, root)
	clock := &extClock{t: laterCut}
	journal := NewJournal(filepath.Join(root, "runs"))
	engine := New(journal, NoFaults{}, clock)
	ctx := context.Background()
	basePlan := planThrough(t, clock, reg, all, baseCut)
	restored, err := engine.Start(ctx, "unverified", basePlan)
	if err != nil {
		t.Fatal(err)
	}
	nextPlan := planThrough(t, clock, reg, all, laterCut)
	if _, err := engine.Extend(ctx, "x", basePlan, nextPlan, restored); !errors.Is(err, ErrExtensionRejected) {
		t.Fatalf("got %v, want ErrExtensionRejected", err)
	}
}

func TestExtensionRejectsMissingTailPayload(t *testing.T) {
	root := t.TempDir()
	reg, all, baseCut, laterCut := extFixture(t, root)
	clock := &extClock{t: laterCut}
	journal := NewJournal(filepath.Join(root, "runs"))
	engine := New(journal, NoFaults{}, clock)
	ctx := context.Background()
	basePlan := planThrough(t, clock, reg, all, baseCut)
	baseRun := restoreAndVerify(t, ctx, engine, clock, "base", basePlan)
	nextPlan := planThrough(t, clock, reg, all, laterCut)

	missing := nextPlan
	seg := missing.Selections["catalog"].Segments[len(basePlan.Selections["catalog"].Segments)]
	if err := os.Remove(seg.Path); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Extend(ctx, "missing", basePlan, missing, baseRun); !errors.Is(err, ErrExtensionRejected) {
		t.Fatalf("got %v, want ErrExtensionRejected", err)
	}
}

func TestExtensionStopsWhenBaseChangesAfterPreflight(t *testing.T) {
	root := t.TempDir()
	reg, all, baseCut, laterCut := extFixture(t, root)
	clock := &extClock{t: laterCut}
	journal := NewJournal(filepath.Join(root, "runs"))
	engine := New(journal, NoFaults{}, clock)
	ctx := context.Background()
	basePlan := planThrough(t, clock, reg, all, baseCut)
	baseRun := restoreAndVerify(t, ctx, engine, clock, "base", basePlan)
	nextPlan := planThrough(t, clock, reg, all, laterCut)

	// Preflight passes; tamper with the verified base output during execution,
	// before the first component materializes. The execution-time digest
	// recheck must fail the extension without publishing that component.
	engine.Faults = FuncInjector(func(ctx context.Context, p FaultPoint, component string) error {
		if p == BeforeComponent && component == "accounts" {
			path := filepath.Join(baseRun.Root, "components", component+".ndjson")
			return os.WriteFile(path, []byte("tampered after preflight\n"), 0o644)
		}
		return nil
	})
	extRun, err := engine.Extend(ctx, "late-tamper", basePlan, nextPlan, baseRun)
	if err == nil || extRun.Status != Failed {
		t.Fatalf("run=%+v err=%v", extRun, err)
	}
	if len(extRun.Progress) != 0 {
		t.Fatalf("extension published components despite tampering: %+v", extRun.Progress)
	}
	// Retrying without tampering must still fail preflight (base digest now
	// differs from the committed progress), never silently rebuild.
	engine.Faults = NoFaults{}
	if _, err := engine.ResumeExtension(ctx, "late-tamper", basePlan, nextPlan); !errors.Is(err, ErrExtensionRejected) {
		t.Fatalf("retry got %v, want ErrExtensionRejected", err)
	}
}

func TestExtensionTailSegmentReplayedOnceAcrossResume(t *testing.T) {
	root := t.TempDir()
	reg, all, baseCut, laterCut := extFixture(t, root)
	clock := &extClock{t: laterCut}
	journal := NewJournal(filepath.Join(root, "runs"))
	engine := New(journal, NoFaults{}, clock)
	ctx := context.Background()
	basePlan := planThrough(t, clock, reg, all, baseCut)
	baseRun := restoreAndVerify(t, ctx, engine, clock, "base", basePlan)
	nextPlan := planThrough(t, clock, reg, all, laterCut)

	// Fail after accounts is committed but before ledger runs; resume must
	// skip accounts and never re-append its tail segments.
	fired := false
	engine.Faults = FuncInjector(func(ctx context.Context, p FaultPoint, component string) error {
		if p == BeforeComponent && component == "ledger" && !fired {
			fired = true
			return errors.New("simulated process loss")
		}
		return nil
	})
	first, err := engine.Extend(ctx, "partial", basePlan, nextPlan, baseRun)
	if err == nil || first.Status != Failed {
		t.Fatalf("run=%+v err=%v", first, err)
	}
	engine.Faults = NoFaults{}
	resumed, err := engine.ResumeExtension(ctx, "partial", basePlan, nextPlan)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Status != Restored {
		t.Fatalf("status=%s", resumed.Status)
	}
	// Ledger uses a distinct key per sequence (e1..e6), so every tail record
	// is retained; the failure/resume boundary must not duplicate any of them.
	b, err := os.ReadFile(filepath.Join(resumed.Root, "components", "ledger.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	if countLines(b) != 6 {
		t.Fatalf("ledger state rows=%d, want 6 (duplicated or missing tail records)", countLines(b))
	}
	if resumed.Progress["accounts"].Digest != first.Progress["accounts"].Digest {
		t.Fatal("committed accounts digest changed during resume")
	}
}

func countLines(b []byte) int {
	n := 0
	for _, ch := range b {
		if ch == '\n' {
			n++
		}
	}
	return n
}
