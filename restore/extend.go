package restore

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"restoreclock/evidence"
	"restoreclock/planner"
)

// ErrExtensionRejected wraps every preflight failure so callers can distinguish
// "the extension is unsafe and the old result stands" from execution errors.
var ErrExtensionRejected = errors.New("extension rejected")

func reject(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrExtensionRejected, fmt.Sprintf(format, args...))
}

// ExtendPreflight proves that every component can advance from the verified
// base cut to the next cut by consuming only the continuous log records after
// the base cut. It is strictly read-only: no run is created and no byte is
// published until every guard passes, so a rejection leaves the old result
// intact. The returned map lists, per component, the segments to append.
//
// Rejection triggers:
//   - the base run is not fully verified (its output is not trusted input);
//   - the registry source changed, including generation, topology or barriers
//     (registry identity covers barrier membership changes);
//   - the next cut is not strictly later than the base cut;
//   - a component's snapshot or selected prefix changed, so the two plans do
//     not share one continuous history;
//   - the first new segment does not start at base last-seq + 1 (missing log);
//   - a tail payload is missing or its digest no longer matches the plan;
//   - the verified base output on disk differs from its committed digest.
func ExtendPreflight(base, next planner.Plan, baseRun Run) (map[string][]evidence.Segment, error) {
	if baseRun.Status != Verified || baseRun.VerificationID == "" {
		return nil, reject("base run %s is not in VERIFIED state", baseRun.ID)
	}
	if baseRun.PlanID != base.ID {
		return nil, reject("base run belongs to plan %s, not %s", baseRun.PlanID, base.ID)
	}
	if base.RegistryGeneration != next.RegistryGeneration || base.RegistryIdentity != next.RegistryIdentity {
		return nil, reject("registry source or barriers changed between cuts: generation %d -> %d", base.RegistryGeneration, next.RegistryGeneration)
	}
	if !sameOrder(base.Order, next.Order) {
		return nil, reject("restore topology changed; a full replay from snapshot is required")
	}
	if !next.Cut.After(base.Cut) {
		return nil, reject("new cut %s is not after base cut %s", next.Cut.UTC().Format(time.RFC3339Nano), base.Cut.UTC().Format(time.RFC3339Nano))
	}
	tails := make(map[string][]evidence.Segment, len(next.Order))
	for _, id := range next.Order {
		baseSel, ok := base.Selections[id]
		if !ok {
			return nil, reject("base plan lacks selection for %s", id)
		}
		nextSel, ok := next.Selections[id]
		if !ok {
			return nil, reject("new plan lacks selection for %s", id)
		}
		if !nextSel.Through.Equal(next.Cut) {
			return nil, reject("component %s coverage ends at %s, before new cut %s", id, nextSel.Through.UTC().Format(time.RFC3339Nano), next.Cut.UTC().Format(time.RFC3339Nano))
		}
		tail, err := extensionTail(id, baseSel, nextSel)
		if err != nil {
			return nil, err
		}
		progress, ok := baseRun.Progress[id]
		if !ok {
			return nil, reject("base run has no committed output for %s", id)
		}
		basePath := filepath.Join(baseRun.Root, "components", id+".ndjson")
		b, err := os.ReadFile(basePath)
		if err != nil {
			return nil, reject("verified output missing for %s: %v", id, err)
		}
		if evidence.DigestBytes(b) != progress.Digest {
			return nil, reject("verified output for %s changed since the base run committed", id)
		}
		// Prove the continuous chain and re-verify every tail payload now, so a
		// missing or altered log stops the extension before publication.
		wantSeq := baseSel.LastSeq + 1
		prevThrough := baseSel.Through
		for _, seg := range tail {
			if seg.FirstSeq != wantSeq {
				return nil, reject("component %s log is not continuous after seq %d: segment %s starts at %d", id, wantSeq-1, seg.ID, seg.FirstSeq)
			}
			if seg.From.Before(prevThrough) {
				return nil, reject("component %s segment %s moves time backwards", id, seg.ID)
			}
			payload, err := os.ReadFile(seg.Path)
			if err != nil {
				return nil, reject("component %s tail payload %s unavailable: %v", id, seg.ID, err)
			}
			if evidence.DigestBytes(payload) != seg.Digest {
				return nil, reject("component %s tail payload %s changed after planning", id, seg.ID)
			}
			wantSeq = seg.LastSeq + 1
			prevThrough = seg.Through
		}
		if wantSeq-1 != nextSel.LastSeq {
			return nil, reject("component %s tail ends at seq %d but the new plan ends at %d", id, wantSeq-1, nextSel.LastSeq)
		}
		tails[id] = tail
	}
	return tails, nil
}

// extensionTail returns the segments in next that follow the base selection,
// requiring the snapshot and the whole base segment prefix to be identical.
func extensionTail(component string, baseSel, nextSel evidence.Selection) ([]evidence.Segment, error) {
	if baseSel.Snapshot.ID != nextSel.Snapshot.ID || baseSel.Snapshot.Digest != nextSel.Snapshot.Digest {
		return nil, reject("component %s snapshot changed; cannot extend from the old base", component)
	}
	if nextSel.LastSeq < baseSel.LastSeq {
		return nil, reject("component %s new plan ends at seq %d, before base seq %d", component, nextSel.LastSeq, baseSel.LastSeq)
	}
	if len(nextSel.Segments) < len(baseSel.Segments) {
		return nil, reject("component %s new plan dropped segments the base run replayed", component)
	}
	for i, baseSeg := range baseSel.Segments {
		nextSeg := nextSel.Segments[i]
		if baseSeg.ID != nextSeg.ID || baseSeg.Digest != nextSeg.Digest {
			return nil, reject("component %s history before the base cut changed (segment %s)", component, baseSeg.ID)
		}
	}
	return append([]evidence.Segment(nil), nextSel.Segments[len(baseSel.Segments):]...), nil
}

// materializeExtension loads the verified component output and applies only
// the preflight-approved tail segments, emitting the same deterministic
// key-sorted state stream as a full snapshot replay. Tail records are digest
// re-checked and must begin exactly at base last-seq + 1 and advance one
// sequence at a time, so a retried extension can neither duplicate nor skip a
// record. The output is byte-identical to replaying the original snapshot and
// every segment through the new cut.
func materializeExtension(basePath, baseDigest string, baseLastSeq uint64, tail []evidence.Segment) ([]byte, int, error) {
	b, err := os.ReadFile(basePath)
	if err != nil {
		return nil, 0, err
	}
	if evidence.DigestBytes(b) != baseDigest {
		return nil, 0, fmt.Errorf("verified component output changed: %s", basePath)
	}
	state := map[string]json.RawMessage{}
	if err := loadState(b, basePath, func(seq uint64) error {
		if seq > baseLastSeq {
			return fmt.Errorf("%s contains sequence %d past the base cut %d", basePath, seq, baseLastSeq)
		}
		return nil
	}, state); err != nil {
		return nil, 0, err
	}
	nextSeq := baseLastSeq + 1 // first tail record must be exactly base+1
	for _, seg := range tail {
		payload, err := os.ReadFile(seg.Path)
		if err != nil {
			return nil, 0, err
		}
		if evidence.DigestBytes(payload) != seg.Digest {
			return nil, 0, fmt.Errorf("payload changed after planning: %s", seg.Path)
		}
		err = loadState(payload, seg.Path, func(seq uint64) error {
			if seq != nextSeq {
				return fmt.Errorf("%s breaks continuous replay: want seq %d got %d", seg.Path, nextSeq, seq)
			}
			nextSeq++
			return nil
		}, state)
		if err != nil {
			return nil, 0, err
		}
	}
	keys := make([]string, 0, len(state))
	for k := range state {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var out bytes.Buffer
	for _, k := range keys {
		out.Write(state[k])
		out.WriteByte('\n')
	}
	return out.Bytes(), len(keys), nil
}

// loadState parses one newline-delimited state stream into the key map.
// checkSeq runs after each record decode and enforces caller-specific sequence
// rules. "delete" records remove the current value; every other op replaces it.
func loadState(b []byte, source string, checkSeq func(uint64) error, state map[string]json.RawMessage) error {
	scan := bufio.NewScanner(bytes.NewReader(b))
	scan.Buffer(make([]byte, 64*1024), 8*1024*1024)
	line := 0
	for scan.Scan() {
		line++
		raw := append([]byte(nil), scan.Bytes()...)
		if len(bytes.TrimSpace(raw)) == 0 {
			continue
		}
		var env recordEnvelope
		if err := json.Unmarshal(raw, &env); err != nil {
			return fmt.Errorf("%s:%d: %w", source, line, err)
		}
		if env.Key == "" {
			return fmt.Errorf("%s:%d: record key is empty", source, line)
		}
		if err := checkSeq(env.Seq); err != nil {
			return err
		}
		if env.Op == "delete" {
			delete(state, env.Key)
		} else {
			state[env.Key] = raw
		}
	}
	return scan.Err()
}

func sameOrder(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
