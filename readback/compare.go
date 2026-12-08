package readback

import (
	"sort"
	"time"
)

type Difference struct {
	Kind   string `json:"kind"`
	Key    string `json:"key"`
	Before any    `json:"before,omitempty"`
	After  any    `json:"after,omitempty"`
}

// ChangeReport summarizes an incremental extension against its verified base
// run. It carries the semantic differences plus the per-component sequence
// high-water marks, so an on-call reviewer can see how far each component
// advanced without replaying any bytes.
type ChangeReport struct {
	BaseRunID        string            `json:"base_run_id"`
	BaseCut          time.Time         `json:"base_cut"`
	LaterRunID       string            `json:"later_run_id"`
	LaterCut         time.Time         `json:"later_cut"`
	Differences      []Difference      `json:"differences"`
	BaseMaxSequence  map[string]uint64 `json:"base_max_sequence"`
	LaterMaxSequence map[string]uint64 `json:"later_max_sequence"`
}

// Compare supports drill-to-drill review without trusting component output
// order. It reports semantic values and ignores read timestamps and digests.
func Compare(a, b View) []Difference {
	out := []Difference{}
	for _, id := range unionAccounts(a.Accounts, b.Accounts) {
		x, xok := a.Accounts[id]
		y, yok := b.Accounts[id]
		if !xok || !yok || x != y {
			out = append(out, Difference{Kind: "account", Key: id, Before: value(x, xok), After: value(y, yok)})
		}
	}
	for _, id := range unionLedger(a.Ledger, b.Ledger) {
		x, xok := a.Ledger[id]
		y, yok := b.Ledger[id]
		if !xok || !yok || x != y {
			out = append(out, Difference{Kind: "ledger", Key: id, Before: value(x, xok), After: value(y, yok)})
		}
	}
	for _, id := range unionCatalog(a.Catalog, b.Catalog) {
		x, xok := a.Catalog[id]
		y, yok := b.Catalog[id]
		if !xok || !yok || x != y {
			out = append(out, Difference{Kind: "catalog", Key: id, Before: value(x, xok), After: value(y, yok)})
		}
	}
	return out
}

func value[T any](v T, ok bool) any {
	if !ok {
		return nil
	}
	return v
}
func unionAccounts(a, b map[string]Account) []string {
	x := map[string]bool{}
	for k := range a {
		x[k] = true
	}
	for k := range b {
		x[k] = true
	}
	return keys(x)
}
func unionLedger(a, b map[string]LedgerEntry) []string {
	x := map[string]bool{}
	for k := range a {
		x[k] = true
	}
	for k := range b {
		x[k] = true
	}
	return keys(x)
}
func unionCatalog(a, b map[string]CatalogItem) []string {
	x := map[string]bool{}
	for k := range a {
		x[k] = true
	}
	for k := range b {
		x[k] = true
	}
	return keys(x)
}
func keys(m map[string]bool) []string {
	x := make([]string, 0, len(m))
	for k := range m {
		x = append(x, k)
	}
	sort.Strings(x)
	return x
}
