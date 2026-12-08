package readback_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"restoreclock/evidence"
	"restoreclock/planner"
	"restoreclock/readback"
	"restoreclock/restore"
	"restoreclock/source"
	"restoreclock/verify"
)

type rec struct {
	Type      string `json:"type"`
	Op        string `json:"op,omitempty"`
	Key       string `json:"key"`
	Seq       uint64 `json:"seq"`
	Tx        string `json:"tx,omitempty"`
	ID        string `json:"id,omitempty"`
	AccountID string `json:"account_id,omitempty"`
	OwnerID   string `json:"owner_id,omitempty"`
	Balance   int64  `json:"balance,omitempty"`
	Delta     int64  `json:"delta,omitempty"`
	Version   int64  `json:"version,omitempty"`
}

func encode(t *testing.T, rows []rec) []byte {
	t.Helper()
	var b []byte
	for _, r := range rows {
		x, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		b = append(b, x...)
		b = append(b, '\n')
	}
	return b
}

func publish(t *testing.T, root, id string, rows []rec) string {
	t.Helper()
	b := encode(t, rows)
	p := filepath.Join(root, "payloads", id+".ndjson")
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, b, 0o644); err != nil {
		t.Fatal(err)
	}
	return evidence.DigestBytes(b)
}

type stepClock struct{ t time.Time }

func (c *stepClock) Now() time.Time { c.t = c.t.Add(time.Millisecond); return c.t }

// fixture builds three components with a snapshot at t0 and one segment at t1.
// The planner therefore cuts at t1, giving a clear before/after boundary for
// post-cut rows that tests append to the restored files.
func fixture(t *testing.T, root string) (source.Registry, planner.Plan, restore.Run, time.Time) {
	t.Helper()
	t0 := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	t2 := t1.Add(time.Minute)
	reg := source.Registry{Generation: 1, CreatedAt: t0, Components: []source.Component{
		{ID: "accounts", Kind: "accounts", Format: 2, Required: true},
		{ID: "ledger", Kind: "ledger", Format: 2, Required: true, Dependencies: []string{"accounts"}},
		{ID: "catalog", Kind: "catalog", Format: 2, Required: true, Dependencies: []string{"ledger"}},
	}, Barriers: []source.Barrier{{ID: "business", Components: []string{"accounts", "ledger", "catalog"}}}}
	byComponent := map[string][]rec{
		"accounts": {{Type: "account", Op: "put", Key: "a1", ID: "a1", Seq: 1, Tx: "seed", Balance: 100}, {Type: "account", Op: "put", Key: "a1", ID: "a1", Seq: 2, Tx: "tx1", Balance: 130}},
		"ledger":   {{Type: "ledger", Op: "put", Key: "e1", ID: "e1", AccountID: "a1", Seq: 1, Tx: "seed", Delta: 100}, {Type: "ledger", Op: "put", Key: "e2", ID: "e2", AccountID: "a1", Seq: 2, Tx: "tx1", Delta: 30}},
		"catalog":  {{Type: "catalog", Op: "put", Key: "c1", ID: "c1", OwnerID: "a1", Seq: 1, Tx: "seed", Version: 1}, {Type: "catalog", Op: "put", Key: "c1", ID: "c1", OwnerID: "a1", Seq: 2, Tx: "tx1", Version: 2}},
	}
	all := map[string]evidence.ComponentEvidence{}
	for _, id := range []string{"accounts", "ledger", "catalog"} {
		snapDigest := publish(t, root, id+"-snapshot", byComponent[id][:1])
		segDigest := publish(t, root, id+"-segment", byComponent[id][1:])
		all[id] = evidence.ComponentEvidence{ComponentID: id, RegistryGeneration: 1, Revision: 1, CollectedAt: t2,
			Snapshot: evidence.Snapshot{ID: id + "-s0", ComponentID: id, Generation: 1, At: t0, LastSeq: 1, Digest: snapDigest, Path: filepath.Join(root, "payloads", id+"-snapshot.ndjson"), Format: 2},
			Segments: []evidence.Segment{{ID: id + "-l1", ComponentID: id, Generation: 1, From: t0, Through: t1, FirstSeq: 2, LastSeq: 2, Digest: segDigest, Path: filepath.Join(root, "payloads", id+"-segment.ndjson"), Format: 2}},
			Barriers: []evidence.BarrierMark{{BarrierID: "business", TxID: "seed", At: t0, Component: id}, {BarrierID: "business", TxID: "tx1", At: t1, Component: id}}}
	}
	clock := &stepClock{t: t2}
	plan, err := planner.New(clock).Build(reg, all)
	if err != nil {
		t.Fatal(err)
	}
	if !plan.Cut.Equal(t1) {
		t.Fatalf("fixture cut=%s want %s", plan.Cut, t1)
	}
	engine := restore.New(restore.NewJournal(filepath.Join(root, "runs")), nil, clock)
	run, err := engine.Start(context.Background(), "rc", plan)
	if err != nil {
		t.Fatal(err)
	}
	return reg, plan, run, t2
}

// appendRows adds rows to a restored component file and advances committed
// progress so both readback modes see the exact published bytes.
func appendRows(t *testing.T, run *restore.Run, component string, rows []rec) {
	t.Helper()
	path := filepath.Join(run.Root, "components", component+".ndjson")
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(encode(t, rows)); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	p := run.Progress[component]
	p.Digest = evidence.DigestBytes(b)
	p.Rows += len(rows)
	p.Bytes = int64(len(b))
	run.Progress[component] = p
}

func postCutRows() map[string][]rec {
	return map[string][]rec{
		"accounts": {{Type: "account", Op: "put", Key: "a1", ID: "a1", Seq: 3, Tx: "tx2", Balance: 120}},
		"ledger":   {{Type: "ledger", Op: "put", Key: "e3", ID: "e3", AccountID: "a1", Seq: 3, Tx: "tx2", Delta: -10}},
		"catalog":  {{Type: "catalog", Op: "put", Key: "c1", ID: "c1", OwnerID: "a1", Seq: 3, Tx: "tx2", Version: 3}},
	}
}

func appendAllPostCut(t *testing.T, run *restore.Run) {
	for id, rows := range postCutRows() {
		appendRows(t, run, id, rows)
	}
}

func TestStrictRejectsPostCutSequence(t *testing.T) {
	root := t.TempDir()
	_, plan, run, _ := fixture(t, root)
	appendAllPostCut(t, &run)
	if _, err := readback.New(nil).Read(run, plan); err == nil {
		t.Fatal("strict readback accepted post-cut sequence")
	}
}

func TestForensicExcludesPostCutAndBindsPlan(t *testing.T) {
	root := t.TempDir()
	_, plan, run, _ := fixture(t, root)
	appendAllPostCut(t, &run)
	view, err := readback.New(nil).ReadForensic(run, plan)
	if err != nil {
		t.Fatal(err)
	}
	if view.PlanID != plan.ID || view.Mode != readback.Forensic {
		t.Fatalf("view identity/mode = %q/%q", view.PlanID, view.Mode)
	}
	if view.Accounts["a1"].Balance != 130 || view.Catalog["c1"].Version != 2 || len(view.Ledger) != 2 {
		t.Fatalf("forensic state leaked post-cut rows: %+v %+v %+v", view.Accounts, view.Catalog, view.Ledger)
	}
	if view.MaxSequence["accounts"] != 2 {
		t.Fatalf("max sequence=%d", view.MaxSequence["accounts"])
	}
	if len(view.Excluded) != 3 {
		t.Fatalf("excluded=%+v", view.Excluded)
	}
	for _, ex := range view.Excluded {
		if ex.Rows != 1 || len(ex.Sequences) != 1 || ex.Sequences[0] != 3 || ex.Digest == "" {
			t.Fatalf("exclusion=%+v", ex)
		}
	}
}

func TestForensicDeleteAfterCutIsIgnoredButAtCutApplies(t *testing.T) {
	root := t.TempDir()
	_, plan, run, _ := fixture(t, root)
	appendRows(t, &run, "accounts", []rec{{Type: "account", Op: "delete", Key: "a1", Seq: 3, Tx: "tx2"}})
	appendRows(t, &run, "catalog", []rec{{Type: "catalog", Op: "delete", Key: "c1", Seq: 2, Tx: "tx1"}})
	view, err := readback.New(nil).ReadForensic(run, plan)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := view.Accounts["a1"]; !ok {
		t.Fatal("post-cut delete removed pre-cut account")
	}
	if _, ok := view.Catalog["c1"]; ok {
		t.Fatal("at-cut delete did not remove catalog item")
	}
}

func TestForensicViewCannotVerify(t *testing.T) {
	root := t.TempDir()
	reg, plan, run, _ := fixture(t, root)
	view, err := readback.New(nil).ReadForensic(run, plan)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := verify.New(nil).Verify(reg, plan, run, view); err == nil {
		t.Fatal("forensic view was accepted for verification/READY")
	}
	strict, err := readback.New(nil).Read(run, plan)
	if err != nil {
		t.Fatal(err)
	}
	report, err := verify.New(nil).Verify(reg, plan, run, strict)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Passed {
		for _, c := range report.Checks {
			if !c.Passed {
				t.Logf("failed: %+v", c)
			}
		}
		t.Fatal("strict view did not verify")
	}
}

func TestForensicPlanMismatchRejected(t *testing.T) {
	root := t.TempDir()
	_, plan, run, _ := fixture(t, root)
	other := plan
	other.ID = "different"
	if _, err := readback.New(nil).ReadForensic(run, other); err == nil {
		t.Fatal("forensic read accepted a plan the run does not share")
	}
}
