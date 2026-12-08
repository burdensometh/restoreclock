package restore_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"restoreclock/evidence"
	"restoreclock/planner"
	"restoreclock/restore"
)

// scriptedMono is a deterministic monotonic source: readings come from a queue
// so tests can model a restart, a deliberate pause, or a broken clock.
type scriptedMono struct {
	mu       sync.Mutex
	epoch    string
	readings []time.Duration
	idx      int
}

func (m *scriptedMono) Monotonic() time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.readings) == 0 {
		return 0
	}
	if m.idx >= len(m.readings) {
		return m.readings[len(m.readings)-1]
	}
	v := m.readings[m.idx]
	m.idx++
	return v
}

func (m *scriptedMono) Epoch() string { return m.epoch }

type seqClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *seqClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(time.Second)
	return c.t
}

func TestAttemptsMeasureRunningSpansOnly(t *testing.T) {
	plan := simplePlan(t, "accounts")
	root := t.TempDir()
	journal := restore.NewJournal(filepath.Join(root, "runs"))
	clock := &seqClock{t: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}

	// Attempt 1 records a start and an end 10s apart, then fails.
	engine := restore.New(journal, restore.FuncInjector(func(context.Context, restore.FaultPoint, string) error {
		return errors.New("power loss")
	}), clock)
	engine.Mono = &scriptedMono{epoch: "boot-a", readings: []time.Duration{60 * time.Second, 70 * time.Second}}
	run, err := engine.Start(context.Background(), "run-1", plan)
	if err == nil || run.Status != restore.Failed {
		t.Fatalf("start run=%+v err=%v", run, err)
	}
	if run.MeasuredNanos() != int64(10*time.Second) {
		t.Fatalf("measured=%d want 10s", run.MeasuredNanos())
	}
	if len(run.Attempts) != 1 || run.Attempts[0].Open() {
		t.Fatalf("attempt ledger=%+v", run.Attempts)
	}
	if err := run.Reconcile(); err != nil {
		t.Fatalf("ledger is inconsistent: %v", err)
	}

	// Attempt 2 begins far later in monotonic time: the operator spent hours
	// replacing evidence. That pause must not be counted as restore work.
	engine.Faults = restore.NoFaults{}
	engine.Mono = &scriptedMono{epoch: "boot-a", readings: []time.Duration{5 * time.Hour, 5*time.Hour + 20*time.Second}}
	run, err = engine.Resume(context.Background(), "run-1", plan)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if run.Status != restore.Restored {
		t.Fatalf("status=%s", run.Status)
	}
	if got, want := run.MeasuredNanos(), int64(30*time.Second); got != want {
		t.Fatalf("measured=%d want %d (pause must be excluded)", got, want)
	}
	if len(run.Attempts) != 2 {
		t.Fatalf("attempts=%d", len(run.Attempts))
	}
	if run.Attempts[1].StartNanos <= run.Attempts[0].EndNanos {
		t.Fatalf("second attempt did not start above the first: %+v", run.Attempts)
	}
	// Wall clock start/end are retained for audit.
	for _, a := range run.Attempts {
		if a.StartedAt.IsZero() || a.EndedAt.IsZero() {
			t.Fatalf("wall clock audit fields missing: %+v", a)
		}
	}
}

func TestAbandonedAttemptClosesAtLastCommittedMarker(t *testing.T) {
	plan := simplePlan(t, "accounts")
	root := t.TempDir()
	journal := restore.NewJournal(filepath.Join(root, "runs"))
	clock := &seqClock{t: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}

	// Write the journal state a dying process leaves behind: an open attempt
	// whose ClockFloor is the marker of its last durable commit.
	dir := filepath.Join(root, "runs", "crash")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	crash := restore.Run{ID: "crash", PlanID: plan.ID, Root: dir, Status: restore.Failed, StartedAt: clock.Now(), UpdatedAt: clock.Now(), Progress: map[string]restore.ComponentProgress{}, AttemptCounter: 1, ClockEpoch: "boot-a", ClockFloor: 90_000_000_000, Attempts: []restore.Attempt{{Seq: 1, Epoch: "boot-a", StartNanos: 60_000_000_000, StartedAt: clock.Now()}}}
	b, err := json.MarshalIndent(crash, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "run.json"), append(b, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}

	engine := restore.New(journal, nil, clock)
	engine.Mono = &scriptedMono{epoch: "boot-a", readings: []time.Duration{10 * time.Hour, 10*time.Hour + 30*time.Second}}
	resumed, err := engine.Resume(context.Background(), "crash", plan)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if resumed.Attempts[0].EndNanos != 90_000_000_000 {
		t.Fatalf("abandoned attempt closed at %d, want last committed marker", resumed.Attempts[0].EndNanos)
	}
	if !resumed.Attempts[0].Abandoned {
		t.Fatal("abandoned attempt not flagged")
	}
	// The 30s before the crash plus the 30s of new work are counted; the ten
	// hours during which nobody was working are not.
	if got, want := resumed.MeasuredNanos(), int64(60*time.Second); got != want {
		t.Fatalf("measured=%d want %d", got, want)
	}
}

func TestRestartWithRegressingClockIsRefused(t *testing.T) {
	plan := simplePlan(t, "accounts")
	root := t.TempDir()
	journal := restore.NewJournal(filepath.Join(root, "runs"))
	clock := &seqClock{t: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}

	engine := restore.New(journal, restore.FuncInjector(func(context.Context, restore.FaultPoint, string) error {
		return errors.New("crash")
	}), clock)
	engine.Mono = &scriptedMono{epoch: "boot-a", readings: []time.Duration{100 * time.Second, 200 * time.Second}}
	if run, err := engine.Start(context.Background(), "regress", plan); err == nil || run.Status != restore.Failed {
		t.Fatalf("start run=%+v err=%v", run, err)
	}

	// A restart reads 50s in the same epoch: below the committed floor. It must
	// not record a negative interval or recompute the old one.
	engine.Faults = restore.NoFaults{}
	engine.Mono = &scriptedMono{epoch: "boot-a", readings: []time.Duration{50 * time.Second}}
	_, err := engine.Resume(context.Background(), "regress", plan)
	if !errors.Is(err, restore.ErrClockRegression) {
		t.Fatalf("resume err=%v want clock regression", err)
	}
}

func TestConcurrentResumeHasOneActiveAttempt(t *testing.T) {
	plan := simplePlan(t, "accounts", "ledger")
	root := t.TempDir()
	journal := restore.NewJournal(filepath.Join(root, "runs"))
	clock := &seqClock{t: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}

	// First process commits accounts, then dies before ledger.
	first := restore.New(journal, restore.FuncInjector(func(_ context.Context, p restore.FaultPoint, component string) error {
		if p == restore.BeforeComponent && component == "ledger" {
			return errors.New("process loss")
		}
		return nil
	}), clock)
	first.Mono = &scriptedMono{epoch: "boot-a", readings: []time.Duration{100 * time.Second, 110 * time.Second}}
	if run, err := first.Start(context.Background(), "shared", plan); err == nil || run.Status != restore.Failed {
		t.Fatalf("start run=%+v err=%v", run, err)
	}

	// One resume holds the attempt and blocks mid-flight.
	block := make(chan struct{})
	holder := restore.New(journal, restore.FuncInjector(func(_ context.Context, p restore.FaultPoint, component string) error {
		if p == restore.BeforeComponent && component == "ledger" {
			<-block
		}
		return nil
	}), clock)
	holder.Mono = &scriptedMono{epoch: "boot-a", readings: []time.Duration{200 * time.Second, 220 * time.Second}}
	done := make(chan error, 1)
	go func() {
		_, err := holder.Resume(context.Background(), "shared", plan)
		done <- err
	}()
	lockPath := filepath.Join(root, "runs", "shared", "attempt.lock")
	deadline := time.Now().Add(5 * time.Second)
	for {
		if b, err := os.ReadFile(lockPath); err == nil && len(b) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("resume never took the attempt lock")
		}
		time.Sleep(time.Millisecond)
	}

	// Every other resume is refused while that attempt is alive.
	second := restore.New(journal, nil, clock)
	if _, err := second.Resume(context.Background(), "shared", plan); !errors.Is(err, restore.ErrAttemptInFlight) {
		t.Fatalf("second resume err=%v want attempt in flight", err)
	}
	close(block)
	if err := <-done; err != nil {
		t.Fatalf("holder resume: %v", err)
	}
	if _, err := os.Stat(lockPath); !os.IsNotExist(err) {
		t.Fatal("lock was not released after the attempt finished")
	}
}

func TestFreezeUsableIsOnceAndDoesNotDrift(t *testing.T) {
	plan := simplePlan(t, "accounts")
	root := t.TempDir()
	journal := restore.NewJournal(filepath.Join(root, "runs"))
	clock := &seqClock{t: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	engine := restore.New(journal, nil, clock)
	engine.Mono = &scriptedMono{epoch: "boot-a", readings: []time.Duration{10 * time.Second, 25 * time.Second}}
	run, err := engine.Start(context.Background(), "freeze", plan)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	if run.Status != restore.Restored {
		t.Fatalf("status=%s", run.Status)
	}
	if _, err := engine.MarkVerified("freeze", "report-1"); err != nil {
		t.Fatalf("mark verified: %v", err)
	}
	at, nanos, err := engine.FreezeUsable("freeze")
	if err != nil {
		t.Fatalf("freeze: %v", err)
	}
	if nanos != int64(15*time.Second) {
		t.Fatalf("nanos=%d want 15s", nanos)
	}
	// A much later query returns the exact frozen pair, not a new reading.
	engine.Clock = &seqClock{t: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)}
	at2, nanos2, err := engine.FreezeUsable("freeze")
	if err != nil {
		t.Fatalf("second freeze: %v", err)
	}
	if !at2.Equal(at) || nanos2 != nanos {
		t.Fatalf("usable instant drifted: %v/%d then %v/%d", at, nanos, at2, nanos2)
	}
	loaded, err := journal.Load("freeze")
	if err != nil {
		t.Fatal(err)
	}
	if !loaded.UsableAt.Equal(at) || loaded.UsableNanos != nanos {
		t.Fatal("frozen values were not persisted")
	}
	// Re-verifying a verified run must return the stored report, not re-time it.
	engine.Mono = &scriptedMono{epoch: "boot-a", readings: []time.Duration{time.Hour}}
	resumed, err := engine.Resume(context.Background(), "freeze", plan)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if !resumed.UsableAt.Equal(at) || resumed.UsableNanos != nanos {
		t.Fatal("verified resume changed the frozen usable instant")
	}
}

func TestJournalRejectsRewrittenAttempts(t *testing.T) {
	plan := simplePlan(t, "accounts")
	root := t.TempDir()
	journal := restore.NewJournal(filepath.Join(root, "runs"))
	if _, err := journal.Create("j", plan.ID, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	base := restore.Run{ID: "j", PlanID: plan.ID, Root: filepath.Join(root, "runs", "j"), Progress: map[string]restore.ComponentProgress{}, AttemptCounter: 1, ClockFloor: 30, RunNanos: 20, Attempts: []restore.Attempt{{Seq: 1, StartNanos: 10, EndNanos: 30}}}
	if err := journal.Update(base); err != nil {
		t.Fatalf("first close: %v", err)
	}
	tampered := base
	tampered.Attempts = []restore.Attempt{{Seq: 1, StartNanos: 10, EndNanos: 25}}
	tampered.RunNanos = 15
	if err := journal.Update(tampered); err == nil {
		t.Fatal("closed interval was rewritten")
	}
	truncated := base
	truncated.Attempts = nil
	truncated.RunNanos = 0
	truncated.AttemptCounter = 0
	if err := journal.Update(truncated); err == nil {
		t.Fatal("attempt history was truncated")
	}
	frozen := base
	frozen.UsableAt = time.Now().UTC()
	frozen.UsableNanos = 20
	if err := journal.Update(frozen); err != nil {
		t.Fatal(err)
	}
	moved := frozen
	moved.UsableAt = frozen.UsableAt.Add(time.Hour)
	if err := journal.Update(moved); err == nil {
		t.Fatal("frozen usable instant was changed")
	}
}

func TestReconcileRejectsNegativeAndOverlapping(t *testing.T) {
	cases := []restore.Run{
		{AttemptCounter: 1, ClockFloor: 30, RunNanos: -5, Attempts: []restore.Attempt{{Seq: 1, StartNanos: 30, EndNanos: 25}}},
		{AttemptCounter: 2, ClockFloor: 100, RunNanos: 40, Attempts: []restore.Attempt{{Seq: 1, StartNanos: 10, EndNanos: 40}, {Seq: 2, StartNanos: 20, EndNanos: 60}}},
		{AttemptCounter: 2, ClockFloor: 60, RunNanos: 25, Attempts: []restore.Attempt{{Seq: 1, StartNanos: 40, EndNanos: 60}, {Seq: 2, StartNanos: 30, EndNanos: 55}}},
		{AttemptCounter: 2, ClockFloor: 60, RunNanos: 20, Attempts: []restore.Attempt{{Seq: 1, StartNanos: 10, EndNanos: 30}, {Seq: 1, StartNanos: 20, EndNanos: 30}}},
	}
	for i, c := range cases {
		if err := c.Reconcile(); err == nil {
			t.Fatalf("case %d accepted: %+v", i, c.Attempts)
		}
	}
}

// simplePlan builds a plan over the named components, each with a real payload
// so execute can publish bytes.
func simplePlan(t *testing.T, components ...string) planner.Plan {
	t.Helper()
	dir := t.TempDir()
	plan := planner.Plan{ID: "plan-1", Order: append([]string(nil), components...), Selections: map[string]evidence.Selection{}}
	for i, id := range components {
		payload := []byte(`{"type":"account","op":"put","key":"a` + string(rune('0'+i)) + `","id":"a","seq":` + string(rune('1'+i)) + `,"balance":5}` + "\n")
		path := filepath.Join(dir, id+".ndjson")
		if err := os.WriteFile(path, payload, 0o644); err != nil {
			t.Fatal(err)
		}
		digest := evidence.DigestBytes(payload)
		at := time.Unix(100, 0).UTC()
		plan.Selections[id] = evidence.Selection{ComponentID: id, Revision: 1, Snapshot: evidence.Snapshot{ID: id + "-s", ComponentID: id, Generation: 1, At: at, LastSeq: uint64(i + 1), Digest: digest, Path: path, Format: 2}, Through: at, LastSeq: uint64(i + 1)}
	}
	return plan
}
