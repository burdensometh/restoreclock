package planner

import (
	"fmt"
	"sort"

	"restoreclock/evidence"
	"restoreclock/source"
)

type Impact struct {
	Changed          []string          `json:"changed"`
	Affected         []string          `json:"affected"`
	OldCut           string            `json:"old_cut"`
	NewCut           string            `json:"new_cut"`
	OldBatchID       string            `json:"old_batch_id"`
	NewBatchID       string            `json:"new_batch_id"`
	Direction        string            `json:"direction"`
	SelectionChanges map[string]string `json:"selection_changes"`
}

// ExplainImpact replans after an evidence replacement and reports graph-wide
// consequences. The caller gets an explicit failure if the replacement makes
// the product unrecoverable; it is never presented as an empty impact.
func (b *Builder) ExplainImpact(reg source.Registry, before Plan, afterEvidence map[string]evidence.ComponentEvidence, afterBatchID string) (Impact, error) {
	after, err := b.BuildWithBatch(reg, afterEvidence, afterBatchID)
	if err != nil {
		return Impact{}, err
	}
	impact := Impact{OldCut: before.Cut.Format("2006-01-02T15:04:05.999999999Z07:00"), NewCut: after.Cut.Format("2006-01-02T15:04:05.999999999Z07:00"), OldBatchID: before.EvidenceBatchID, NewBatchID: after.EvidenceBatchID, SelectionChanges: map[string]string{}}
	if after.Cut.Before(before.Cut) {
		impact.Direction = "REGRESSED"
	} else if after.Cut.After(before.Cut) {
		impact.Direction = "ADVANCED"
	} else {
		impact.Direction = "UNCHANGED"
	}
	for _, id := range reg.ActiveIDs() {
		oldID := before.EvidenceIdentities[id]
		newID := after.EvidenceIdentities[id]
		if oldID != newID {
			impact.Changed = append(impact.Changed, id)
			impact.SelectionChanges[id] = fmt.Sprintf("revision %d -> %d", before.Selections[id].Revision, after.Selections[id].Revision)
			impact.Affected = append(impact.Affected, id)
			impact.Affected = append(impact.Affected, reg.Downstream(id)...)
		} else if before.Selections[id].LastSeq != after.Selections[id].LastSeq {
			impact.SelectionChanges[id] = fmt.Sprintf("last sequence %d -> %d", before.Selections[id].LastSeq, after.Selections[id].LastSeq)
		}
	}
	impact.Changed = unique(impact.Changed)
	impact.Affected = unique(impact.Affected)
	return impact, nil
}

func unique(in []string) []string {
	seen := map[string]bool{}
	out := []string{}
	for _, v := range in {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	sort.Strings(out)
	return out
}
