package planner

import (
	"sort"
	"time"

	"restoreclock/evidence"
	"restoreclock/source"
)

// ReferenceCut is deliberately simple and allocation-heavy. Benchmarks and
// author probes use it as an independent correctness oracle for optimized cut
// selection rather than comparing an algorithm with itself.
func ReferenceCut(reg source.Registry, all map[string]evidence.ComponentEvidence) (time.Time, bool) {
	ids := reg.ActiveIDs()
	if len(ids) == 0 {
		return time.Time{}, false
	}
	pool := []time.Time{}
	for _, id := range ids {
		pool = append(pool, all[id].CoverageTimes()...)
	}
	sort.Slice(pool, func(i, j int) bool { return pool[i].After(pool[j]) })
	for _, cut := range pool {
		ok := true
		for _, id := range ids {
			found := false
			for _, candidate := range all[id].CoverageTimes() {
				if candidate.Equal(cut) {
					found = true
					break
				}
			}
			if !found {
				ok = false
				break
			}
		}
		if !ok {
			continue
		}
		if _, bad := barrierFailure(reg, all, cut, ids); bad {
			continue
		}
		return cut, true
	}
	return time.Time{}, false
}
