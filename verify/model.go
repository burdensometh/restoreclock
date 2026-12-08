package verify

import "time"

type Check struct {
	Code   string `json:"code"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail"`
}

// Report is the immutable conclusion of one verification evaluation. Its ID
// is the content hash of the report body (with ID left empty), so identical
// conclusions share an identity and distinct conclusions never overwrite
// each other: reports live at <root>/<run_id>/<report_id>.json.
type Report struct {
	ID          string    `json:"id"`
	RunID       string    `json:"run_id"`
	PlanID      string    `json:"plan_id"`
	Cut         time.Time `json:"cut"`
	VerifiedAt  time.Time `json:"verified_at"`
	UsableNanos int64     `json:"usable_nanos"`
	Passed      bool      `json:"passed"`
	// ViewDigest fingerprints the independent readback view this conclusion
	// was computed from. It binds a report to the exact restored bytes that
	// were checked and drives same-view conclusion reuse.
	ViewDigest string  `json:"view_digest,omitempty"`
	Checks     []Check `json:"checks"`
}

// Conclusion is the persisted verdict of a verification attempt. It mirrors
// restore.VerificationState's PASSED/FAILED values but lives in the verify
// package because attempts and reports are owned here.
type Conclusion string

const (
	ConclusionPassed Conclusion = "PASSED"
	ConclusionFailed Conclusion = "FAILED"
)

func ConclusionFor(passed bool) Conclusion {
	if passed {
		return ConclusionPassed
	}
	return ConclusionFailed
}

// FailedCheckCodes returns the codes of the checks that failed in a report,
// sorted in evaluation order (checks are appended in a fixed order).
func FailedCheckCodes(r Report) []string {
	var codes []string
	for _, c := range r.Checks {
		if !c.Passed {
			codes = append(codes, c.Code)
		}
	}
	return codes
}

// Attempt is one independent verification attempt recorded for a run. The
// ledger is append-only: attempts are never mutated or deleted, and the run
// contract only projects the latest one. A repeated verification of the same
// view reuses the prior attempt's conclusion instead of minting a new one.
type Attempt struct {
	// ID is the per-run ledger identity, assigned deterministically as
	// "att-<sequence>" so crash reconciliation reproduces the same record.
	ID string `json:"id"`
	// Seq is the monotonic, 1-based position of the attempt within the run.
	Seq    int    `json:"seq"`
	RunID  string `json:"run_id"`
	PlanID string `json:"plan_id,omitempty"`
	// ReportID references the immutable Report artifact holding the full
	// check details. Several attempts may in principle reference one report,
	// but same-view dedupe makes each distinct view own exactly one attempt.
	ReportID string `json:"report_id"`
	// ViewDigest is the fingerprint of the readback view under test.
	ViewDigest string     `json:"view_digest,omitempty"`
	Conclusion Conclusion `json:"conclusion"`
	Passed     bool       `json:"passed"`
	// Reused is true when the attempt resolved to a conclusion already
	// recorded for the same view rather than running a fresh evaluation.
	Reused bool `json:"reused,omitempty"`
	// FailedChecks lists the failing check codes for a failed conclusion.
	FailedChecks []string `json:"failed_checks,omitempty"`
	// CreatedAt is when the conclusion was produced (the report's VerifiedAt
	// for freshly evaluated and reconciled attempts).
	CreatedAt time.Time `json:"created_at"`
}

// History is the append-only attempt ledger for one run, persisted as
// <root>/<run_id>/attempts.json via temp-file plus rename publication.
type History struct {
	RunID     string    `json:"run_id"`
	Attempts  []Attempt `json:"attempts"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Latest returns the most recently recorded attempt. The ledger is ordered
// by monotonic Seq; the boolean is false when no attempt exists.
func (h History) Latest() (Attempt, bool) {
	if len(h.Attempts) == 0 {
		return Attempt{}, false
	}
	return h.Attempts[len(h.Attempts)-1], true
}

// FindByView returns the earliest recorded attempt that verified the given
// view fingerprint. Same-view repeats reuse that attempt's conclusion.
func (h History) FindByView(viewDigest string) (Attempt, bool) {
	if viewDigest == "" {
		return Attempt{}, false
	}
	for i := range h.Attempts {
		if h.Attempts[i].ViewDigest == viewDigest {
			return h.Attempts[i], true
		}
	}
	return Attempt{}, false
}
