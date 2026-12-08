package restore

import (
	"time"
)

type Status string

const (
	Pending  Status = "PENDING"
	Running  Status = "RUNNING"
	Restored Status = "RESTORED"
	Verified Status = "VERIFIED"
	Failed   Status = "FAILED"
)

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
	BaseRunID      string                       `json:"base_run_id,omitempty"`
	Root           string                       `json:"root"`
	Status         Status                       `json:"status"`
	StartedAt      time.Time                    `json:"started_at"`
	UpdatedAt      time.Time                    `json:"updated_at"`
	UsableAt       time.Time                    `json:"usable_at,omitempty"`
	ElapsedNanos   int64                        `json:"elapsed_nanos"`
	Progress       map[string]ComponentProgress `json:"progress"`
	Failure        string                       `json:"failure,omitempty"`
	VerificationID string                       `json:"verification_id,omitempty"`
}
