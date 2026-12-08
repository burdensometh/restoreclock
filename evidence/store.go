package evidence

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

var (
	ErrRevisionConflict = errors.New("evidence revision conflict")
	ErrDigestMismatch   = errors.New("evidence payload digest mismatch")
)

type Store struct {
	root string
	mu   sync.RWMutex
}

func NewStore(root string) *Store { return &Store{root: root} }

func (s *Store) Put(expected uint64, e ComponentEvidence) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := e.Validate(); err != nil {
		return err
	}
	current, err := s.latestUnlocked(e.ComponentID)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	curRev := uint64(0)
	if err == nil {
		curRev = current.Revision
	}
	if expected != curRev || e.Revision != curRev+1 {
		return fmt.Errorf("%w: current=%d expected=%d next=%d", ErrRevisionConflict, curRev, expected, e.Revision)
	}
	if err := s.verifyPayloads(e); err != nil {
		return err
	}
	b, err := json.MarshalIndent(e, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Join(s.root, safe(e.ComponentID))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	path := filepath.Join(dir, fmt.Sprintf("%020d.json", e.Revision))
	return writeAtomic(path, append(b, '\n'))
}

func (s *Store) Revoke(component string, expected uint64, reason string) (ComponentEvidence, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	old, err := s.latestUnlocked(component)
	if err != nil {
		return ComponentEvidence{}, err
	}
	if old.Revision != expected {
		return ComponentEvidence{}, fmt.Errorf("%w: current=%d expected=%d", ErrRevisionConflict, old.Revision, expected)
	}
	next := old
	next.Revision++
	next.Revoked = true
	next.RevokeReason = reason
	b, err := json.MarshalIndent(next, "", "  ")
	if err != nil {
		return ComponentEvidence{}, err
	}
	path := filepath.Join(s.root, safe(component), fmt.Sprintf("%020d.json", next.Revision))
	if err := writeAtomic(path, append(b, '\n')); err != nil {
		return ComponentEvidence{}, err
	}
	return next, nil
}

// Latest returns the revision visible through the current head pointer. When
// no batch has ever been committed it falls back to the highest on-disk
// revision so per-component publication remains usable.
func (s *Store) Latest(component string) (ComponentEvidence, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	head, err := s.headUnlocked()
	if err == nil {
		revision, ok := head.Revisions[component]
		if !ok {
			return ComponentEvidence{}, os.ErrNotExist
		}
		return s.revisionUnlocked(component, revision)
	}
	if !os.IsNotExist(err) {
		return ComponentEvidence{}, err
	}
	return s.latestUnlocked(component)
}

func (s *Store) revisionUnlocked(component string, revision uint64) (ComponentEvidence, error) {
	path := filepath.Join(s.root, safe(component), fmt.Sprintf("%020d.json", revision))
	b, err := os.ReadFile(path)
	if err != nil {
		return ComponentEvidence{}, err
	}
	var e ComponentEvidence
	if err := json.Unmarshal(b, &e); err != nil {
		return ComponentEvidence{}, err
	}
	if e.ComponentID != component || e.Revision != revision {
		return ComponentEvidence{}, fmt.Errorf("stored evidence for %s revision %d does not match identity", component, revision)
	}
	return e, e.Validate()
}

func (s *Store) latestUnlocked(component string) (ComponentEvidence, error) {
	dir := filepath.Join(s.root, safe(component))
	entries, err := os.ReadDir(dir)
	if err != nil {
		return ComponentEvidence{}, err
	}
	max := uint64(0)
	var name string
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		n, err := strconv.ParseUint(strings.TrimSuffix(entry.Name(), ".json"), 10, 64)
		if err == nil && n > max {
			max, name = n, entry.Name()
		}
	}
	if max == 0 {
		return ComponentEvidence{}, os.ErrNotExist
	}
	b, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		return ComponentEvidence{}, err
	}
	var e ComponentEvidence
	if err := json.Unmarshal(b, &e); err != nil {
		return ComponentEvidence{}, err
	}
	return e, e.Validate()
}

func (s *Store) LatestAll(components []string) (map[string]ComponentEvidence, error) {
	all, _, _, err := s.Snapshot(components)
	return all, err
}

// Snapshot reads every requested component under one shared lock and from the
// same head pointer, and returns that head. A planner that used separate Latest
// calls could otherwise split a batch switch and build a plan from mixed
// revisions. hasHead is false for legacy per-component publication.
func (s *Store) Snapshot(components []string) (map[string]ComponentEvidence, Head, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make(map[string]ComponentEvidence, len(components))
	ids := append([]string(nil), components...)
	sort.Strings(ids)
	head, err := s.headUnlocked()
	hasHead := err == nil
	if err != nil && !os.IsNotExist(err) {
		return nil, Head{}, false, err
	}
	for _, id := range ids {
		var e ComponentEvidence
		var err error
		if hasHead {
			revision, ok := head.Revisions[id]
			if !ok {
				return nil, Head{}, false, fmt.Errorf("component %s: %w", id, os.ErrNotExist)
			}
			e, err = s.revisionUnlocked(id, revision)
		} else {
			e, err = s.latestUnlocked(id)
		}
		if err != nil {
			return nil, Head{}, false, fmt.Errorf("component %s: %w", id, err)
		}
		result[id] = e
	}
	return result, head, hasHead, nil
}

func (s *Store) verifyPayloads(e ComponentEvidence) error {
	check := func(path, digest string) error {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		b, err := io.ReadAll(f)
		if err != nil {
			return err
		}
		actual := DigestBytes(b)
		if actual != digest {
			return fmt.Errorf("%w: %s expected=%s actual=%s", ErrDigestMismatch, path, digest, actual)
		}
		return nil
	}
	if err := check(e.Snapshot.Path, e.Snapshot.Digest); err != nil {
		return err
	}
	for _, seg := range e.Segments {
		if err := check(seg.Path, seg.Digest); err != nil {
			return err
		}
	}
	return nil
}

func safe(id string) string {
	r := strings.NewReplacer("/", "_", "\\", "_", "..", "_")
	return r.Replace(id)
}

func writeAtomic(path string, b []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".evidence-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if err := f.Chmod(0o644); err != nil {
		f.Close()
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(name, path)
}
