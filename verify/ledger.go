package verify

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"restoreclock/readback"
)

// HistoryFile is the fixed name of the append-only attempt ledger inside a
// run's report directory.
const HistoryFile = "attempts.json"

// ErrHistoryCorrupt is returned when a persisted ledger cannot be decoded.
var ErrHistoryCorrupt = errors.New("verification attempt ledger is corrupt")

func historyPath(root, runID string) string {
	return filepath.Join(root, runID, HistoryFile)
}

// LoadHistory returns the run's attempt ledger. A missing ledger is an empty
// history rather than an error: a run that has never been verified simply has
// no attempts.
func (s *Store) LoadHistory(runID string) (History, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loadHistoryUnlocked(runID)
}

func (s *Store) loadHistoryUnlocked(runID string) (History, error) {
	h := History{RunID: runID, Attempts: []Attempt{}}
	b, err := os.ReadFile(historyPath(s.Root, runID))
	if err != nil {
		if os.IsNotExist(err) {
			return h, nil
		}
		return History{}, err
	}
	if err := json.Unmarshal(b, &h); err != nil {
		return History{}, fmt.Errorf("%w: %s: %v", ErrHistoryCorrupt, historyPath(s.Root, runID), err)
	}
	if h.RunID == "" {
		h.RunID = runID
	}
	if h.Attempts == nil {
		h.Attempts = []Attempt{}
	}
	// Defensive ordering: the contract is monotonic by Seq regardless of
	// how the file was produced.
	sort.SliceStable(h.Attempts, func(i, j int) bool { return h.Attempts[i].Seq < h.Attempts[j].Seq })
	return h, nil
}

func (s *Store) saveHistoryUnlocked(h History) error {
	b, err := json.MarshalIndent(h, "", "  ")
	if err != nil {
		return err
	}
	path := historyPath(s.Root, h.RunID)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return writeAtomic(path, append(b, '\n'))
}

// AppendAttempt records one independent verification attempt. Sequence and
// deterministic attempt ID are assigned from the current ledger. Appending an
// attempt whose ReportID is already recorded is a no-op returning the current
// ledger, which makes retry/reconciliation idempotent.
func (s *Store) AppendAttempt(a Attempt) (History, error) {
	if strings.TrimSpace(a.RunID) == "" {
		return History{}, errors.New("attempt run id is required")
	}
	if strings.TrimSpace(a.ReportID) == "" {
		return History{}, errors.New("attempt report id is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	h, err := s.loadHistoryUnlocked(a.RunID)
	if err != nil {
		return History{}, err
	}
	for _, existing := range h.Attempts {
		if existing.ReportID == a.ReportID {
			return h, nil
		}
	}
	a.Seq = len(h.Attempts) + 1
	if a.ID == "" {
		a.ID = fmt.Sprintf("att-%06d", a.Seq)
	}
	if a.Conclusion == "" {
		a.Conclusion = ConclusionFor(a.Passed)
	}
	a.Passed = a.Conclusion == ConclusionPassed
	if a.CreatedAt.IsZero() {
		a.CreatedAt = time.Now().UTC()
	}
	h.Attempts = append(h.Attempts, a)
	h.UpdatedAt = a.CreatedAt
	if err := s.saveHistoryUnlocked(h); err != nil {
		return History{}, err
	}
	return h, nil
}

// FindAttemptByView returns the first attempt recorded for the given view
// fingerprint. It is the reuse lookup for repeated verification of one view.
func (s *Store) FindAttemptByView(runID, viewDigest string) (Attempt, bool, error) {
	h, err := s.LoadHistory(runID)
	if err != nil {
		return Attempt{}, false, err
	}
	a, ok := h.FindByView(viewDigest)
	return a, ok, nil
}

// ReconcileRun makes the durable attempt ledger agree with the immutable
// report files and returns the reconciled history.
//
// It is the deterministic recovery path for a process interrupted between
// publishing a report and advancing the run contract: every report file not
// yet referenced by the ledger is backfilled as an attempt, ordered by
// verification time and report identity so repeated reconciliation produces
// the same sequence and attempt IDs. The caller then projects the latest
// attempt onto the run journal. Reconciliation is idempotent.
func (s *Store) ReconcileRun(runID string) (History, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	h, err := s.loadHistoryUnlocked(runID)
	if err != nil {
		return History{}, err
	}
	dir := filepath.Join(s.Root, runID)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return h, nil
		}
		return History{}, err
	}
	referenced := make(map[string]bool, len(h.Attempts))
	for _, a := range h.Attempts {
		referenced[a.ReportID] = true
	}
	type orphan struct {
		report Report
	}
	var orphans []orphan
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(name, ".json") || name == HistoryFile {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return History{}, err
		}
		var r Report
		if err := json.Unmarshal(b, &r); err != nil {
			return History{}, fmt.Errorf("decode report %s: %w", name, err)
		}
		if r.RunID != runID {
			return History{}, fmt.Errorf("report %s belongs to run %q, not %q", name, r.RunID, runID)
		}
		if r.ID == "" {
			r.ID = strings.TrimSuffix(name, ".json")
		}
		if referenced[r.ID] {
			continue
		}
		orphans = append(orphans, orphan{report: r})
	}
	if len(orphans) == 0 {
		return h, nil
	}
	sort.Slice(orphans, func(i, j int) bool {
		ti, tj := orphans[i].report.VerifiedAt, orphans[j].report.VerifiedAt
		if ti.Equal(tj) {
			return orphans[i].report.ID < orphans[j].report.ID
		}
		return ti.Before(tj)
	})
	for _, o := range orphans {
		r := o.report
		seq := len(h.Attempts) + 1
		a := Attempt{
			ID:           fmt.Sprintf("att-%06d", seq),
			Seq:          seq,
			RunID:        runID,
			PlanID:       r.PlanID,
			ReportID:     r.ID,
			ViewDigest:   r.ViewDigest,
			Conclusion:   ConclusionFor(r.Passed),
			Passed:       r.Passed,
			FailedChecks: FailedCheckCodes(r),
			CreatedAt:    r.VerifiedAt,
		}
		h.Attempts = append(h.Attempts, a)
		referenced[r.ID] = true
	}
	h.UpdatedAt = h.Attempts[len(h.Attempts)-1].CreatedAt
	if err := s.saveHistoryUnlocked(h); err != nil {
		return History{}, err
	}
	return h, nil
}

// FingerprintView returns a stable content fingerprint of the independently
// read view. The wall-clock ReadAt stamp is excluded so two reads of the same
// published bytes produce the same fingerprint; JSON map encoding is
// deterministic because encoding/json sorts map keys.
func FingerprintView(v readback.View) string {
	copyView := v
	copyView.ReadAt = time.Time{}
	b, err := json.Marshal(copyView)
	if err != nil {
		// Every field of View is JSON-serializable; a failure here is a
		// programming error, not a runtime condition.
		panic(fmt.Sprintf("fingerprint readback view: %v", err))
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
