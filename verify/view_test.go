package verify_test

import (
	"time"

	"restoreclock/readback"
)

func testView() readback.View {
	return readback.View{
		RunID:  "run-1",
		PlanID: "plan-1",
		ReadAt: time.Date(2026, 12, 8, 3, 0, 0, 0, time.UTC),
		Accounts: map[string]readback.Account{
			"a1": {ID: "a1", Balance: 120, Seq: 3, Tx: "tx2"},
		},
		Ledger: map[string]readback.LedgerEntry{
			"e1": {ID: "e1", AccountID: "a1", Delta: 100, Seq: 1, Tx: "seed"},
			"e2": {ID: "e2", AccountID: "a1", Delta: 30, Seq: 2, Tx: "tx1"},
			"e3": {ID: "e3", AccountID: "a1", Delta: -10, Seq: 3, Tx: "tx2"},
		},
		Catalog: map[string]readback.CatalogItem{
			"c1": {ID: "c1", OwnerID: "a1", Version: 3, Seq: 3, Tx: "tx2"},
		},
		MaxSequence: map[string]uint64{"accounts": 3, "ledger": 3, "catalog": 3},
		Digests:     map[string]string{"accounts": "aa", "ledger": "bb", "catalog": "cc"},
		UnknownRows: map[string]int{},
	}
}
