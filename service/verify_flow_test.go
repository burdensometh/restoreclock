package service_test

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"restoreclock/evidence"
	"restoreclock/planner"
	"restoreclock/readback"
	"restoreclock/restore"
	"restoreclock/service"
	"restoreclock/source"
	"restoreclock/verify"
)

func TestVerifyRunFreezesUsableTimeAcrossQueries(t *testing.T) {
	root := t.TempDir()
	reg, all, now := fixture(t, root)

	regStore := source.NewStore(root + "/registry.json")
	if err := regStore.Put(0, reg); err != nil {
		t.Fatal(err)
	}
	evStore := evidence.NewStore(root + "/evidence")
	for _, e := range all {
		if err := evStore.Put(0, e); err != nil {
			t.Fatalf("evidence %s: %v", e.ComponentID, err)
		}
	}
	clock := &stepClock{t: now}
	o := &service.Orchestrator{
		Registry: regStore, Evidence: evStore,
		Plans:    planner.Store{Root: root + "/plans"},
		Planner:  planner.New(clock),
		Runs:     restore.New(restore.NewJournal(root+"/runs"), nil, clock),
		Reader:   readback.New(clock),
		Verifier: verify.New(clock),
		Reports:  verify.Store{Root: root + "/reports"},
		Receipts: &service.Receipts{Root: root + "/receipts"},
	}
	plan, err := o.CreatePlan()
	if err != nil {
		t.Fatal(err)
	}
	run, err := o.StartRun(context.Background(), plan.ID, "k1", []byte(`{"plan_id":"`+plan.ID+`"}`))
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != restore.Restored {
		t.Fatalf("status=%s", run.Status)
	}
	report, err := o.VerifyRun(context.Background(), run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Passed {
		t.Fatalf("report=%+v", report)
	}
	if report.UsableNanos <= 0 {
		t.Fatalf("usable nanos=%d", report.UsableNanos)
	}
	stored, err := o.Runs.Journal.Load(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status != restore.Verified || stored.UsableNanos != report.UsableNanos || stored.UsableAt.IsZero() {
		t.Fatalf("frozen run state=%+v", stored)
	}
	// A later verify call must return the exact stored report and frozen time.
	again, err := o.VerifyRun(context.Background(), run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if again.ID != report.ID || again.UsableNanos != report.UsableNanos || !again.VerifiedAt.Equal(report.VerifiedAt) {
		t.Fatalf("query drifted: %+v vs %+v", report, again)
	}
	reread, _ := o.Runs.Journal.Load(run.ID)
	if !reread.UsableAt.Equal(stored.UsableAt) || reread.UsableNanos != stored.UsableNanos {
		t.Fatal("frozen values changed after repeated query")
	}
}

type stepClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *stepClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(time.Millisecond)
	return c.t
}

// Mark returns the most recent reading without advancing it, for assertions.
func (c *stepClock) Mark() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func fixture(t *testing.T, root string) (source.Registry, map[string]evidence.ComponentEvidence, time.Time) {
	t.Helper()
	t0 := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	reg := source.Registry{Generation: 1, CreatedAt: t0, Components: []source.Component{{ID: "accounts", Kind: "accounts", Format: 2, Required: true}, {ID: "ledger", Kind: "ledger", Format: 2, Required: true, Dependencies: []string{"accounts"}}}, Barriers: []source.Barrier{{ID: "business", Components: []string{"accounts", "ledger"}}}}
	payload := map[string]string{
		"accounts": `{"type":"account","op":"put","key":"a1","id":"a1","seq":1,"tx":"seed","balance":100}` + "\n",
		"ledger":   `{"type":"ledger","op":"put","key":"e1","id":"e1","account_id":"a1","seq":1,"tx":"seed","delta":100}` + "\n",
	}
	all := map[string]evidence.ComponentEvidence{}
	for id, body := range payload {
		path := root + "/payloads/" + id + ".ndjson"
		mustWrite(t, path, []byte(body))
		d := evidence.DigestBytes([]byte(body))
		all[id] = evidence.ComponentEvidence{ComponentID: id, RegistryGeneration: 1, Revision: 1, CollectedAt: t1,
			Snapshot: evidence.Snapshot{ID: id + "-s", ComponentID: id, Generation: 1, At: t0, LastSeq: 1, Digest: d, Path: path, Format: 2},
			Barriers: []evidence.BarrierMark{{BarrierID: "business", TxID: "seed", At: t0, Component: id}}}
	}
	return reg, all, t1
}

func mustWrite(t *testing.T, path string, b []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
}
