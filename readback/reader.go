package readback

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"restoreclock/planner"
	"restoreclock/restore"
)

type Clock interface{ Now() time.Time }
type realClock struct{}

func (realClock) Now() time.Time { return time.Now().UTC() }

type Reader struct{ Clock Clock }

func New(clock Clock) *Reader {
	if clock == nil {
		clock = realClock{}
	}
	return &Reader{Clock: clock}
}

type rawRecord struct {
	Type      string `json:"type"`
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

// Read parses only the atomically published component files. It does not trust
// replay row counts or in-memory state, which keeps verification independent.
func (r *Reader) Read(run restore.Run, plan planner.Plan) (View, error) {
	if run.PlanID != plan.ID {
		return View{}, fmt.Errorf("run plan mismatch")
	}
	view := View{RunID: run.ID, PlanID: plan.ID, ReadAt: r.Clock.Now(), Accounts: map[string]Account{}, Ledger: map[string]LedgerEntry{}, Catalog: map[string]CatalogItem{}, MaxSequence: map[string]uint64{}, Digests: map[string]string{}, UnknownRows: map[string]int{}}
	for _, component := range plan.Order {
		progress, ok := run.Progress[component]
		if !ok {
			return View{}, fmt.Errorf("component %s is not committed", component)
		}
		path := filepath.Join(run.Root, "components", component+".ndjson")
		f, err := os.Open(path)
		if err != nil {
			return View{}, err
		}
		h := sha256.New()
		scan := bufio.NewScanner(f)
		scan.Buffer(make([]byte, 64*1024), 8*1024*1024)
		line := 0
		for scan.Scan() {
			line++
			raw := append([]byte(nil), scan.Bytes()...)
			h.Write(raw)
			h.Write([]byte{'\n'})
			var rec rawRecord
			if err := json.Unmarshal(raw, &rec); err != nil {
				f.Close()
				return View{}, fmt.Errorf("%s:%d: %w", path, line, err)
			}
			if rec.Seq > view.MaxSequence[component] {
				view.MaxSequence[component] = rec.Seq
			}
			switch rec.Type {
			case "account":
				id := rec.ID
				if id == "" {
					id = rec.Key
				}
				view.Accounts[id] = Account{ID: id, Balance: rec.Balance, Seq: rec.Seq, Tx: rec.Tx}
			case "ledger":
				id := rec.ID
				if id == "" {
					id = rec.Key
				}
				view.Ledger[id] = LedgerEntry{ID: id, AccountID: rec.AccountID, Delta: rec.Delta, Seq: rec.Seq, Tx: rec.Tx}
			case "catalog":
				id := rec.ID
				if id == "" {
					id = rec.Key
				}
				view.Catalog[id] = CatalogItem{ID: id, OwnerID: rec.OwnerID, Version: rec.Version, Seq: rec.Seq, Tx: rec.Tx}
			default:
				view.UnknownRows[component]++
			}
		}
		if err := scan.Err(); err != nil {
			f.Close()
			return View{}, err
		}
		if err := f.Close(); err != nil {
			return View{}, err
		}
		digest := hex.EncodeToString(h.Sum(nil))
		view.Digests[component] = digest
		if digest != progress.Digest {
			return View{}, fmt.Errorf("component %s digest differs from committed progress", component)
		}
		if selection, ok := plan.Selections[component]; ok && view.MaxSequence[component] > selection.LastSeq {
			return View{}, fmt.Errorf("component %s contains sequence %d past plan %d", component, view.MaxSequence[component], selection.LastSeq)
		}
	}
	return view, nil
}
