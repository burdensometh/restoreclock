package readback

import "time"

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
	ReadAt      time.Time              `json:"read_at"`
	Accounts    map[string]Account     `json:"accounts"`
	Ledger      map[string]LedgerEntry `json:"ledger"`
	Catalog     map[string]CatalogItem `json:"catalog"`
	MaxSequence map[string]uint64      `json:"max_sequence"`
	Digests     map[string]string      `json:"digests"`
	UnknownRows map[string]int         `json:"unknown_rows"`
}
