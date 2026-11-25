package verify

import "time"

type Check struct {
	Code   string `json:"code"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail"`
}

type Report struct {
	ID          string    `json:"id"`
	RunID       string    `json:"run_id"`
	PlanID      string    `json:"plan_id"`
	Cut         time.Time `json:"cut"`
	VerifiedAt  time.Time `json:"verified_at"`
	UsableNanos int64     `json:"usable_nanos"`
	Passed      bool      `json:"passed"`
	Checks      []Check   `json:"checks"`
}
