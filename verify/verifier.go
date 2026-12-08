package verify

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"restoreclock/planner"
	"restoreclock/readback"
	"restoreclock/restore"
	"restoreclock/source"
)

type Clock interface{ Now() time.Time }
type realClock struct{}

func (realClock) Now() time.Time { return time.Now().UTC() }

type Verifier struct{ Clock Clock }

func New(clock Clock) *Verifier {
	if clock == nil {
		clock = realClock{}
	}
	return &Verifier{Clock: clock}
}

func (v *Verifier) Verify(reg source.Registry, plan planner.Plan, run restore.Run, view readback.View) (Report, error) {
	if run.PlanID != plan.ID || view.PlanID != plan.ID {
		return Report{}, fmt.Errorf("plan identity is not shared by plan, run and readback")
	}
	report := Report{RunID: run.ID, PlanID: plan.ID, Cut: plan.Cut, VerifiedAt: v.Clock.Now(), UsableNanos: run.ElapsedNanos, Passed: true}
	add := func(code string, passed bool, detail string) {
		report.Checks = append(report.Checks, Check{Code: code, Passed: passed, Detail: detail})
		if !passed {
			report.Passed = false
		}
	}
	if run.Status != restore.Restored && run.Status != restore.Verified {
		add("run_state", false, "run has not completed isolated restore")
	} else {
		add("run_state", true, "all planned components committed")
	}
	order, err := reg.RestoreOrder()
	if err != nil {
		return Report{}, err
	}
	// A scoped plan freezes its own member set: the verifier must judge order
	// against the closure, not the whole active registry. Legacy plans carry
	// no scope and fall back to the full topology.
	expectedOrder := order
	inScope := map[string]bool{}
	if len(plan.ScopeComponents) > 0 {
		for _, id := range plan.ScopeComponents {
			inScope[id] = true
		}
		expectedOrder = make([]string, 0, len(plan.ScopeComponents))
		for _, id := range order {
			if inScope[id] {
				expectedOrder = append(expectedOrder, id)
			}
		}
	}
	if equalStrings(expectedOrder, plan.Order) {
		add("dependency_order", true, "plan follows frozen closure topology")
	} else {
		add("dependency_order", false, "plan order differs from frozen closure topology")
	}
	for _, id := range plan.Order {
		sel, ok := plan.Selections[id]
		if !ok {
			add("selection:"+id, false, "selection missing")
			continue
		}
		if !sel.Through.Equal(plan.Cut) {
			add("coverage:"+id, false, fmt.Sprintf("coverage ends %s, cut is %s", sel.Through, plan.Cut))
		} else {
			add("coverage:"+id, true, "continuous evidence reaches common cut")
		}
		if view.MaxSequence[id] > sel.LastSeq {
			add("sequence:"+id, false, "readback extends past selected evidence")
		} else {
			add("sequence:"+id, true, "readback sequence is bounded by plan")
		}
	}
	// The readback view only contains plan.Order components, and the closure
	// rule guarantees every upstream dependency is a member, so references
	// observed inside the view must resolve within it.
	for id, entry := range view.Ledger {
		if _, ok := view.Accounts[entry.AccountID]; !ok {
			add("ledger_ref:"+id, false, "ledger account "+entry.AccountID+" is absent at common cut")
		}
	}
	for id, item := range view.Catalog {
		if _, ok := view.Accounts[item.OwnerID]; !ok {
			add("catalog_ref:"+id, false, "catalog owner "+item.OwnerID+" is absent at common cut")
		}
	}
	// The synthetic product contract stores account balances as the sum of all
	// retained ledger entries for that account. This catches duplicate replay.
	sums := map[string]int64{}
	for _, entry := range view.Ledger {
		sums[entry.AccountID] += entry.Delta
	}
	for id, account := range view.Accounts {
		if sums[id] != account.Balance {
			add("balance:"+id, false, fmt.Sprintf("account=%d ledger=%d", account.Balance, sums[id]))
		} else {
			add("balance:"+id, true, "account balance equals independently summed ledger")
		}
	}
	// A materialized snapshot retains current values, not every historical value.
	// Compare the transaction attached to each component's highest visible
	// sequence. This catches a cut that exposes only part of the newest barrier
	// transaction without falsely requiring overwritten historical values.
	type txHead struct {
		tx  string
		seq uint64
	}
	heads := map[string]txHead{}
	for _, a := range view.Accounts {
		if a.Seq >= heads["accounts"].seq {
			heads["accounts"] = txHead{a.Tx, a.Seq}
		}
	}
	for _, e := range view.Ledger {
		if e.Seq >= heads["ledger"].seq {
			heads["ledger"] = txHead{e.Tx, e.Seq}
		}
	}
	for _, i := range view.Catalog {
		if i.Seq >= heads["catalog"].seq {
			heads["catalog"] = txHead{i.Tx, i.Seq}
		}
	}
	for _, barrier := range reg.Barriers {
		// Barriers crossing the frozen closure are out of scope for this
		// drill; planner construction guarantees no partially-in-scope
		// barrier reaches verification.
		if len(plan.ScopeComponents) > 0 {
			fullyInside := true
			for _, member := range barrier.Components {
				if !inScope[member] {
					fullyInside = false
					break
				}
			}
			if !fullyInside {
				continue
			}
		}
		want := ""
		mismatch := []string{}
		for _, member := range barrier.Components {
			h := heads[member]
			if h.tx == "" {
				mismatch = append(mismatch, member+"=<empty>")
				continue
			}
			if want == "" {
				want = h.tx
			} else if h.tx != want {
				mismatch = append(mismatch, member+"="+h.tx)
			}
		}
		sort.Strings(mismatch)
		if len(mismatch) > 0 {
			add("barrier:"+barrier.ID, false, fmt.Sprintf("newest transaction mismatch, expected %s: %v", want, mismatch))
		} else {
			add("barrier:"+barrier.ID, true, "newest transaction is present in every barrier member")
		}
	}
	if len(view.UnknownRows) > 0 {
		for id, n := range view.UnknownRows {
			if n > 0 {
				add("unknown:"+id, false, fmt.Sprintf("%d unknown rows", n))
			}
		}
	}
	report.ID = ""
	b, err := json.Marshal(report)
	if err != nil {
		return Report{}, err
	}
	sum := sha256.Sum256(b)
	report.ID = hex.EncodeToString(sum[:])
	return report, nil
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
