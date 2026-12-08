package restore

import (
	"time"
)

type Status string

const (
	// Pending is a run record created but not yet executed.
	Pending Status = "PENDING"
	// Running means restore execution is in progress (or the process died
	// while it was running; Resume reconciles committed components).
	Running Status = "RUNNING"
	// Restored means every planned component was published and committed,
	// but the latest verification conclusion is absent or failed. A restored
	// run is never READY until its latest verification passes.
	Restored Status = "RESTORED"
	// Ready is the contracted terminal-usable state: restore is complete and
	// the LATEST recorded verification conclusion passed. A failed
	// re-verification projects the run back to Restored; old reports remain
	// on disk and in the attempt history.
	Ready Status = "READY"
	// Verified is the legacy status set by Engine.MarkVerified. New
	// verification recording projects a passing conclusion to Ready; Verified
	// stays accepted as an equivalent completed state.
	Verified Status = "VERIFIED"
	// Failed means restore execution itself failed (distinct from a restore
	// that completed but its verification proved inconsistent).
	Failed Status = "FAILED"
)

// VerificationState is the explicit verification contract projected onto the
// run journal. It lets the API distinguish "never verified" from "verified
// and proven inconsistent" from "latest verification passed".
type VerificationState string

const (
	VerificationUnverified VerificationState = "UNVERIFIED"
	VerificationPassed     VerificationState = "PASSED"
	VerificationFailed     VerificationState = "FAILED"
)

// Verification is the run-journal projection of the append-only verify
// attempt ledger (owned by the verify package). It is updated only from the
// latest ledger conclusion and is always deterministic from the durable
// reports and ledger files.
type Verification struct {
	// State is the latest conclusion: UNVERIFIED, PASSED or FAILED.
	State VerificationState `json:"state"`
	// Ready is true exactly when State is PASSED. It is the contract-level
	// guard that a failed conclusion can never be reported as ready.
	Ready bool `json:"ready"`
	// AttemptCount is the number of independent attempts recorded so far.
	AttemptCount int `json:"attempt_count"`
	// LatestAttemptID references the latest ledger attempt.
	LatestAttemptID string `json:"latest_attempt_id,omitempty"`
	// LatestReportID references the immutable report of the latest attempt.
	LatestReportID string `json:"latest_report_id,omitempty"`
	// ViewDigest is the fingerprint of the latest verified read view.
	ViewDigest string `json:"view_digest,omitempty"`
	// Passed duplicates State == PASSED for convenient consumers.
	Passed bool `json:"passed"`
	// VerifiedAt is when the latest conclusion was produced.
	VerifiedAt time.Time `json:"verified_at,omitempty"`
}

// Usable reports whether the run's state contract permits consumers to treat
// the restored data as usable: the lifecycle status is READY (or the legacy
// VERIFIED) and the projected verification conclusion passed.
func (r Run) Usable() bool {
	return (r.Status == Ready || r.Status == Verified) && r.Verification.Ready
}

type ComponentProgress struct {
	ComponentID string    `json:"component_id"`
	PlanID      string    `json:"plan_id"`
	Digest      string    `json:"digest"`
	Rows        int       `json:"rows"`
	Bytes       int64     `json:"bytes"`
	CommittedAt time.Time `json:"committed_at"`
}

type Run struct {
	ID             string                       `json:"id"`
	PlanID         string                       `json:"plan_id"`
	Root           string                       `json:"root"`
	Status         Status                       `json:"status"`
	StartedAt      time.Time                    `json:"started_at"`
	UpdatedAt      time.Time                    `json:"updated_at"`
	UsableAt       time.Time                    `json:"usable_at,omitempty"`
	ElapsedNanos   int64                        `json:"elapsed_nanos"`
	Progress       map[string]ComponentProgress `json:"progress"`
	Failure        string                       `json:"failure,omitempty"`
	VerificationID string                       `json:"verification_id,omitempty"`
	// Verification is the refactored state contract: independent attempt
	// history lives in the verify store; this block is the latest conclusion
	// projection served by GET /v1/runs/{id}.
	Verification Verification `json:"verification"`
}
