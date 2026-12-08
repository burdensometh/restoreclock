package planner

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"time"

	"restoreclock/evidence"
)

type Plan struct {
	ID                 string                        `json:"id"`
	RegistryIdentity   string                        `json:"registry_identity"`
	RegistryGeneration uint64                        `json:"registry_generation"`
	EvidenceBatchID    string                        `json:"evidence_batch_id"`
	EvidenceSetID      string                        `json:"evidence_set_id"`
	CreatedAt          time.Time                     `json:"created_at"`
	Cut                time.Time                     `json:"cut"`
	Order              []string                      `json:"order"`
	Selections         map[string]evidence.Selection `json:"selections"`
	EvidenceIdentities map[string]string             `json:"evidence_identities"`
	Reasons            []Reason                      `json:"reasons"`
}

type Reason struct {
	Component string    `json:"component,omitempty"`
	Candidate time.Time `json:"candidate,omitempty"`
	Code      string    `json:"code"`
	Detail    string    `json:"detail"`
}

type NoCommonCut struct {
	Reasons []Reason
}

func (e *NoCommonCut) Error() string { return "no common recoverable cut" }

func (p Plan) CanonicalID() (string, error) {
	copyP := p
	copyP.ID = ""
	copyP.CreatedAt = time.Time{}
	copyP.Reasons = append([]Reason(nil), p.Reasons...)
	sort.Slice(copyP.Reasons, func(i, j int) bool {
		if copyP.Reasons[i].Code == copyP.Reasons[j].Code {
			if copyP.Reasons[i].Component == copyP.Reasons[j].Component {
				return copyP.Reasons[i].Detail < copyP.Reasons[j].Detail
			}
			return copyP.Reasons[i].Component < copyP.Reasons[j].Component
		}
		return copyP.Reasons[i].Code < copyP.Reasons[j].Code
	})
	b, err := json.Marshal(copyP)
	if err != nil {
		return "", err
	}
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:]), nil
}
