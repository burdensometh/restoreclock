package restore

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"sort"

	"restoreclock/evidence"
)

type recordEnvelope struct {
	Seq uint64 `json:"seq"`
	Op  string `json:"op"`
	Key string `json:"key"`
}

// materialize reads the frozen snapshot and selected segments, validates every
// digest again at execution time, and emits one deterministic state stream.
// Snapshot records are full values. Log records replace or delete values by key.
func materialize(selection evidence.Selection) ([]byte, int, error) {
	paths := []struct{ path, digest string }{{selection.Snapshot.Path, selection.Snapshot.Digest}}
	for _, s := range selection.Segments {
		paths = append(paths, struct{ path, digest string }{s.Path, s.Digest})
	}
	state := map[string]json.RawMessage{}
	lastSeq := uint64(0)
	for fileIndex, item := range paths {
		b, err := os.ReadFile(item.path)
		if err != nil {
			return nil, 0, err
		}
		if actual := evidence.DigestBytes(b); actual != item.digest {
			return nil, 0, fmt.Errorf("payload changed after planning: %s", item.path)
		}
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
				return nil, 0, fmt.Errorf("%s:%d: %w", item.path, line, err)
			}
			if env.Key == "" {
				return nil, 0, fmt.Errorf("%s:%d: record key is empty", item.path, line)
			}
			if fileIndex > 0 && env.Seq <= lastSeq {
				return nil, 0, fmt.Errorf("%s:%d: non-increasing sequence %d after %d", item.path, line, env.Seq, lastSeq)
			}
			if env.Seq > lastSeq {
				lastSeq = env.Seq
			}
			if env.Op == "delete" {
				delete(state, env.Key)
			} else {
				state[env.Key] = raw
			}
		}
		if err := scan.Err(); err != nil {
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
