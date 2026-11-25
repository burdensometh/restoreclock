package restoreclock_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"restoreclock/evidence"
	"restoreclock/planner"
	"restoreclock/readback"
	"restoreclock/restore"
	"restoreclock/source"
	"restoreclock/verify"
)

type fixedClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fixedClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(time.Millisecond)
	return c.t
}

type record struct {
	Type      string `json:"type"`
	Op        string `json:"op"`
	Key       string `json:"key"`
	Seq       uint64 `json:"seq"`
	Tx        string `json:"tx,omitempty"`
	ID        string `json:"id"`
	AccountID string `json:"account_id,omitempty"`
	OwnerID   string `json:"owner_id,omitempty"`
	Balance   int64  `json:"balance,omitempty"`
	Delta     int64  `json:"delta,omitempty"`
	Version   int64  `json:"version,omitempty"`
}

func line(t *testing.T, v record) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return append(b, '\n')
}
func write(t *testing.T, path string, b []byte) string {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
	return evidence.DigestBytes(b)
}

func buildFixture(t *testing.T, root string) (source.Registry, map[string]evidence.ComponentEvidence, time.Time) {
	t.Helper()
	t0 := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	t2 := t1.Add(time.Minute)
	reg := source.Registry{Generation: 1, CreatedAt: t0, Components: []source.Component{{ID: "accounts", Kind: "accounts", Format: 2, Required: true}, {ID: "ledger", Kind: "ledger", Format: 2, Required: true, Dependencies: []string{"accounts"}}, {ID: "catalog", Kind: "catalog", Format: 2, Required: true, Dependencies: []string{"ledger"}}}, Barriers: []source.Barrier{{ID: "business", Components: []string{"accounts", "ledger", "catalog"}}}}
	records := map[string][][]record{
		"accounts": {{{Type: "account", Op: "put", Key: "a1", ID: "a1", Seq: 1, Tx: "seed", Balance: 100}}, {{Type: "account", Op: "put", Key: "a1", ID: "a1", Seq: 2, Tx: "tx1", Balance: 130}}, {{Type: "account", Op: "put", Key: "a1", ID: "a1", Seq: 3, Tx: "tx2", Balance: 120}}},
		"ledger":   {{{Type: "ledger", Op: "put", Key: "e1", ID: "e1", AccountID: "a1", Seq: 1, Tx: "seed", Delta: 100}}, {{Type: "ledger", Op: "put", Key: "e2", ID: "e2", AccountID: "a1", Seq: 2, Tx: "tx1", Delta: 30}}, {{Type: "ledger", Op: "put", Key: "e3", ID: "e3", AccountID: "a1", Seq: 3, Tx: "tx2", Delta: -10}}},
		"catalog":  {{{Type: "catalog", Op: "put", Key: "c1", ID: "c1", OwnerID: "a1", Seq: 1, Tx: "seed", Version: 1}}, {{Type: "catalog", Op: "put", Key: "c1", ID: "c1", OwnerID: "a1", Seq: 2, Tx: "tx1", Version: 2}}, {{Type: "catalog", Op: "put", Key: "c1", ID: "c1", OwnerID: "a1", Seq: 3, Tx: "tx2", Version: 3}}},
	}
	all := map[string]evidence.ComponentEvidence{}
	for _, id := range []string{"accounts", "ledger", "catalog"} {
		paths := []string{}
		digests := []string{}
		for i, set := range records[id] {
			var b []byte
			for _, r := range set {
				b = append(b, line(t, r)...)
			}
			p := filepath.Join(root, "payloads", fmt.Sprintf("%s-%d.ndjson", id, i))
			paths = append(paths, p)
			digests = append(digests, write(t, p, b))
		}
		all[id] = evidence.ComponentEvidence{ComponentID: id, RegistryGeneration: 1, Revision: 1, CollectedAt: t2, Snapshot: evidence.Snapshot{ID: id + "-s0", ComponentID: id, Generation: 1, At: t0, LastSeq: 1, Digest: digests[0], Path: paths[0], Format: 2}, Segments: []evidence.Segment{{ID: id + "-l1", ComponentID: id, Generation: 1, From: t0, Through: t1, FirstSeq: 2, LastSeq: 2, Digest: digests[1], Path: paths[1], Format: 2}, {ID: id + "-l2", ComponentID: id, Generation: 1, From: t1, Through: t2, FirstSeq: 3, LastSeq: 3, Digest: digests[2], Path: paths[2], Format: 2}}, Barriers: []evidence.BarrierMark{{BarrierID: "business", TxID: "seed", At: t0, Component: id}, {BarrierID: "business", TxID: "tx1", At: t1, Component: id}, {BarrierID: "business", TxID: "tx2", At: t2, Component: id}}}
	}
	return reg, all, t2
}

func TestEndToEndRestoreReadbackAndVerify(t *testing.T) {
	root := t.TempDir()
	reg, all, t2 := buildFixture(t, root)
	clock := &fixedClock{t: t2}
	builder := planner.New(clock)
	plan, err := builder.Build(reg, all)
	if err != nil {
		t.Fatal(err)
	}
	journal := restore.NewJournal(filepath.Join(root, "runs"))
	engine := restore.New(journal, nil, clock)
	run, err := engine.Start(context.Background(), "drill-1", plan)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != restore.Restored {
		t.Fatalf("status=%s", run.Status)
	}
	view, err := readback.New(clock).Read(run, plan)
	if err != nil {
		t.Fatal(err)
	}
	if got := view.Accounts["a1"].Balance; got != 120 {
		t.Fatalf("balance=%d", got)
	}
	if len(view.Ledger) != 3 {
		t.Fatalf("ledger rows=%d", len(view.Ledger))
	}
	if view.Catalog["c1"].Version != 3 {
		t.Fatalf("catalog=%+v", view.Catalog["c1"])
	}
	report, err := verify.New(clock).Verify(reg, plan, run, view)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Passed {
		for _, c := range report.Checks {
			if !c.Passed {
				t.Logf("failed: %+v", c)
			}
		}
		t.Fatal("verification failed")
	}
	if report.ID == "" {
		t.Fatal("report identity missing")
	}
}

func TestResumeAfterPublishBeforeProgressIsIdempotent(t *testing.T) {
	root := t.TempDir()
	reg, all, t2 := buildFixture(t, root)
	clock := &fixedClock{t: t2}
	plan, err := planner.New(clock).Build(reg, all)
	if err != nil {
		t.Fatal(err)
	}
	journal := restore.NewJournal(filepath.Join(root, "runs"))
	fired := false
	faults := restore.FuncInjector(func(ctx context.Context, p restore.FaultPoint, component string) error {
		if p == restore.AfterPublish && component == "ledger" && !fired {
			fired = true
			return errors.New("simulated process loss")
		}
		return nil
	})
	engine := restore.New(journal, faults, clock)
	run, err := engine.Start(context.Background(), "drill-resume", plan)
	if err == nil || run.Status != restore.Failed {
		t.Fatalf("run=%+v err=%v", run, err)
	}
	if _, ok := run.Progress["ledger"]; ok {
		t.Fatal("ledger progress committed despite fault")
	}
	engine.Faults = restore.NoFaults{}
	run, err = engine.Resume(context.Background(), run.ID, plan)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != restore.Restored {
		t.Fatalf("status=%s", run.Status)
	}
	view, err := readback.New(clock).Read(run, plan)
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Ledger) != 3 {
		t.Fatalf("duplicate or missing ledger rows: %d", len(view.Ledger))
	}
	report, err := verify.New(clock).Verify(reg, plan, run, view)
	if err != nil || !report.Passed {
		t.Fatalf("report=%+v err=%v", report, err)
	}
}

func TestFrozenEvidenceMutationStopsRestore(t *testing.T) {
	root := t.TempDir()
	reg, all, t2 := buildFixture(t, root)
	clock := &fixedClock{t: t2}
	plan, err := planner.New(clock).Build(reg, all)
	if err != nil {
		t.Fatal(err)
	}
	path := all["accounts"].Segments[1].Path
	if err := os.WriteFile(path, []byte("tampered\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run, err := restore.New(restore.NewJournal(filepath.Join(root, "runs")), nil, clock).Start(context.Background(), "tamper", plan)
	if err == nil {
		t.Fatal("tampered evidence restored")
	}
	if run.Status != restore.Failed {
		t.Fatalf("status=%s", run.Status)
	}
}

func TestReadbackRejectsPostCutSequence(t *testing.T) {
	root := t.TempDir()
	reg, all, t2 := buildFixture(t, root)
	clock := &fixedClock{t: t2}
	plan, err := planner.New(clock).Build(reg, all)
	if err != nil {
		t.Fatal(err)
	}
	engine := restore.New(restore.NewJournal(filepath.Join(root, "runs")), nil, clock)
	run, err := engine.Start(context.Background(), "extra", plan)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(run.Root, "components", "accounts.ndjson")
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write(line(t, record{Type: "account", Op: "put", Key: "a2", ID: "a2", Seq: 99, Balance: 1}))
	_ = f.Close()
	if _, err := readback.New(clock).Read(run, plan); err == nil {
		t.Fatal("changed component accepted")
	}
	_ = reg
}
