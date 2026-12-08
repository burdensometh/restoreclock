package readback

import "time"

// Mode selects how a component file that reaches past the plan cut is handled.
//
// Strict is the verification path: any record beyond the selected sequence
// bound (or any byte-level difference from the committed progress) is an error.
// Forensic is the incident-analysis path: records inside the cut are returned
// as state, while records beyond the cut are reported separately instead of
// rejecting the whole file. A forensic view never authorises READY/verification.
type Mode string

const (
	Strict   Mode = "strict"
	Forensic Mode = "forensic"

	// Aliases kept for callers that prefer qualified names.
	ModeStrict   = Strict
	ModeForensic = Forensic
)

// Exclusion records the post-cut rows that forensic readback intentionally
// left out of a component's returned state.
type Exclusion struct {
	Component string   `json:"component"`
	Sequences []uint64 `json:"sequences"`
	Rows      int      `json:"rows"`
	Digest    string   `json:"digest"`
}

type Account struct {
	ID      string `json:"id"`
	Balance int64  `json:"balance"`
	Seq     uint64 `json:"seq"`
	Tx      string `json:"tx,omitempty"`
}

type LedgerEntry struct {
	ID        string `json:"id"`
	AccountID string `json:"account_id"`
	Delta     int64  `json:"delta"`
	Seq       uint64 `json:"seq"`
	Tx        string `json:"tx,omitempty"`
}

type CatalogItem struct {
	ID      string `json:"id"`
	OwnerID string `json:"owner_id"`
	Version int64  `json:"version"`
	Seq     uint64 `json:"seq"`
	Tx      string `json:"tx,omitempty"`
}

type View struct {
	RunID       string                 `json:"run_id"`
	PlanID      string                 `json:"plan_id"`
	Mode        Mode                   `json:"mode"`
	ReadAt      time.Time              `json:"read_at"`
	Accounts    map[string]Account     `json:"accounts"`
	Ledger      map[string]LedgerEntry `json:"ledger"`
	Catalog     map[string]CatalogItem `json:"catalog"`
	MaxSequence map[string]uint64      `json:"max_sequence"`
	Digests     map[string]string      `json:"digests"`
	UnknownRows map[string]int         `json:"unknown_rows"`
	Excluded    []Exclusion            `json:"excluded,omitempty"`
}
