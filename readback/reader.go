package readback

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"restoreclock/evidence"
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
	Op        string `json:"op"`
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

type scannedRow struct {
	raw  []byte
	rec  rawRecord
	line int
}

// Read is the strict readback used for verification. Any record beyond the
// plan's selected sequence bound rejects the whole component.
func (r *Reader) Read(run restore.Run, plan planner.Plan) (View, error) {
	return r.ReadMode(run, plan, Strict)
}

// ReadForensic returns only state at or before the plan cut. Records beyond the
// cut are excluded from the view and reported per component. A forensic view is
// analysis-only and must never be used to mark a run READY/verified.
func (r *Reader) ReadForensic(run restore.Run, plan planner.Plan) (View, error) {
	return r.ReadMode(run, plan, Forensic)
}

// ReadMode parses only the atomically published component files. It does not
// trust replay row counts or in-memory state, which keeps verification
// independent. Both modes bind their view to the same plan identity.
func (r *Reader) ReadMode(run restore.Run, plan planner.Plan, mode Mode) (View, error) {
	if mode == "" {
		mode = Strict
	}
	if mode != Strict && mode != Forensic {
		return View{}, fmt.Errorf("unsupported readback mode %q", mode)
	}
	if run.PlanID != plan.ID {
		return View{}, fmt.Errorf("run plan mismatch")
	}
	view := View{RunID: run.ID, PlanID: plan.ID, Mode: mode, ReadAt: r.Clock.Now(), Accounts: map[string]Account{}, Ledger: map[string]LedgerEntry{}, Catalog: map[string]CatalogItem{}, MaxSequence: map[string]uint64{}, Digests: map[string]string{}, UnknownRows: map[string]int{}}
	for _, component := range plan.Order {
		progress, ok := run.Progress[component]
		if !ok {
			return View{}, fmt.Errorf("component %s is not committed", component)
		}
		selection, selected := plan.Selections[component]
		if mode == Forensic && !selected {
			return View{}, fmt.Errorf("plan lacks selection for %s", component)
		}
		path := filepath.Join(run.Root, "components", component+".ndjson")
		rows, fullDigest, err := scanComponent(path)
		if err != nil {
			return View{}, err
		}
		if mode == Strict {
			if err := applyStrict(&view, component, rows, selection, selected, progress.Digest, fullDigest); err != nil {
				return View{}, err
			}
			continue
		}
		// Forensic analysis still requires the published file to be the exact
		// bytes the run committed; only the sequence boundary is relaxed.
		if fullDigest != progress.Digest {
			return View{}, fmt.Errorf("component %s digest differs from committed progress", component)
		}
		if err := applyForensic(&view, component, rows, selection); err != nil {
			return View{}, err
		}
	}
	return view, nil
}

func scanComponent(path string) ([]scannedRow, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, "", err
	}
	defer f.Close()
	h := sha256.New()
	scan := bufio.NewScanner(f)
	scan.Buffer(make([]byte, 64*1024), 8*1024*1024)
	rows := []scannedRow{}
	line := 0
	for scan.Scan() {
		line++
		raw := append([]byte(nil), scan.Bytes()...)
		h.Write(raw)
		h.Write([]byte{'\n'})
		var rec rawRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			return nil, "", fmt.Errorf("%s:%d: %w", path, line, err)
		}
		rows = append(rows, scannedRow{raw: raw, rec: rec, line: line})
	}
	if err := scan.Err(); err != nil {
		return nil, "", err
	}
	return rows, hex.EncodeToString(h.Sum(nil)), nil
}

func applyStrict(view *View, component string, rows []scannedRow, selection evidence.Selection, selected bool, committedDigest, actualDigest string) error {
	for _, row := range rows {
		if err := applyRecord(view, component, row.rec); err != nil {
			return err
		}
	}
	view.Digests[component] = actualDigest
	if actualDigest != committedDigest {
		return fmt.Errorf("component %s digest differs from committed progress", component)
	}
	if selected && view.MaxSequence[component] > selection.LastSeq {
		return fmt.Errorf("component %s contains sequence %d past plan %d", component, view.MaxSequence[component], selection.LastSeq)
	}
	return nil
}

func applyForensic(view *View, component string, rows []scannedRow, selection evidence.Selection) error {
	// Sequence order matters: a delete at or before the cut removes the key,
	// while a delete after the cut must not affect returned state. In-cut rows
	// are ordered by sequence; excluded rows are ordered the same way and only
	// reported, never applied.
	included := []scannedRow{}
	excluded := []scannedRow{}
	for _, row := range rows {
		if row.rec.Seq > selection.LastSeq {
			excluded = append(excluded, row)
			continue
		}
		included = append(included, row)
	}
	sort.SliceStable(included, func(i, j int) bool { return included[i].rec.Seq < included[j].rec.Seq })
	h := sha256.New()
	for _, row := range included {
		h.Write(row.raw)
		h.Write([]byte{'\n'})
		if err := applyRecord(view, component, row.rec); err != nil {
			return err
		}
	}
	view.Digests[component] = hex.EncodeToString(h.Sum(nil))
	if len(excluded) == 0 {
		return nil
	}
	sort.SliceStable(excluded, func(i, j int) bool { return excluded[i].rec.Seq < excluded[j].rec.Seq })
	ex := Exclusion{Component: component, Rows: len(excluded)}
	eh := sha256.New()
	for _, row := range excluded {
		ex.Sequences = append(ex.Sequences, row.rec.Seq)
		eh.Write(row.raw)
		eh.Write([]byte{'\n'})
	}
	ex.Digest = hex.EncodeToString(eh.Sum(nil))
	view.Excluded = append(view.Excluded, ex)
	return nil
}

func applyRecord(view *View, component string, rec rawRecord) error {
	if rec.Seq > view.MaxSequence[component] {
		view.MaxSequence[component] = rec.Seq
	}
	id := rec.ID
	if id == "" {
		id = rec.Key
	}
	isDelete := rec.Op == "delete"
	if id == "" && !isDelete {
		return fmt.Errorf("component %s record %d has no key", component, rec.Seq)
	}
	switch rec.Type {
	case "account":
		if isDelete {
			delete(view.Accounts, id)
		} else {
			view.Accounts[id] = Account{ID: id, Balance: rec.Balance, Seq: rec.Seq, Tx: rec.Tx}
		}
	case "ledger":
		if isDelete {
			delete(view.Ledger, id)
		} else {
			view.Ledger[id] = LedgerEntry{ID: id, AccountID: rec.AccountID, Delta: rec.Delta, Seq: rec.Seq, Tx: rec.Tx}
		}
	case "catalog":
		if isDelete {
			delete(view.Catalog, id)
		} else {
			view.Catalog[id] = CatalogItem{ID: id, OwnerID: rec.OwnerID, Version: rec.Version, Seq: rec.Seq, Tx: rec.Tx}
		}
	default:
		view.UnknownRows[component]++
	}
	return nil
}
