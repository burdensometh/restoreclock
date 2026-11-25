package restore

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

type Inspection struct {
	RunID      string               `json:"run_id"`
	PlanID     string               `json:"plan_id"`
	Complete   bool                 `json:"complete"`
	Components []InspectedComponent `json:"components"`
	Problems   []string             `json:"problems,omitempty"`
}
type InspectedComponent struct {
	ID        string `json:"id"`
	Path      string `json:"path"`
	Bytes     int64  `json:"bytes"`
	Digest    string `json:"digest"`
	Committed bool   `json:"committed"`
}

// InspectRun recomputes durable facts after a process restart. It does not
// repair the run; Resume remains the only operation allowed to publish state.
func InspectRun(run Run, order []string) Inspection {
	result := Inspection{RunID: run.ID, PlanID: run.PlanID, Complete: true}
	ids := append([]string(nil), order...)
	sort.Strings(ids)
	for _, id := range ids {
		path := filepath.Join(run.Root, "components", id+".ndjson")
		item := InspectedComponent{ID: id, Path: path}
		progress, committed := run.Progress[id]
		item.Committed = committed
		b, err := os.ReadFile(path)
		if err != nil {
			result.Complete = false
			result.Problems = append(result.Problems, fmt.Sprintf("%s: %v", id, err))
			result.Components = append(result.Components, item)
			continue
		}
		item.Bytes = int64(len(b))
		sum := sha256.Sum256(b)
		item.Digest = hex.EncodeToString(sum[:])
		if !committed {
			result.Complete = false
			result.Problems = append(result.Problems, id+": published bytes lack committed progress")
		} else if item.Digest != progress.Digest {
			result.Complete = false
			result.Problems = append(result.Problems, id+": digest differs from progress")
		}
		result.Components = append(result.Components, item)
	}
	return result
}
