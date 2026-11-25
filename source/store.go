package source

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

var ErrGenerationConflict = errors.New("registry generation conflict")

type Store struct {
	path string
	mu   sync.RWMutex
}

func NewStore(path string) *Store { return &Store{path: path} }

func (s *Store) Load() (Registry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return load(s.path)
}

func load(path string) (Registry, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Registry{}, err
	}
	var raw struct {
		Format int `json:"format"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return Registry{}, fmt.Errorf("decode registry envelope: %w", err)
	}
	var r Registry
	switch raw.Format {
	case 1:
		r, err = DecodeLegacyV1(b)
	case CurrentFormat:
		var env Envelope
		err = json.Unmarshal(b, &env)
		r = env.Registry
	default:
		return Registry{}, fmt.Errorf("unsupported registry format %d", raw.Format)
	}
	if err != nil {
		return Registry{}, err
	}
	if err := r.Validate(); err != nil {
		return Registry{}, fmt.Errorf("invalid registry: %w", err)
	}
	return r, nil
}

type Envelope struct {
	Format   int      `json:"format"`
	Registry Registry `json:"registry"`
}

// Put atomically publishes the next registry generation. expected is zero only
// for initial creation; subsequent writes must name the current generation.
func (s *Store) Put(expected uint64, r Registry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := r.Validate(); err != nil {
		return err
	}
	current := uint64(0)
	if old, err := load(s.path); err == nil {
		current = old.Generation
	} else if !os.IsNotExist(err) {
		return err
	}
	if current != expected || r.Generation != current+1 {
		return fmt.Errorf("%w: current=%d expected=%d next=%d", ErrGenerationConflict, current, expected, r.Generation)
	}
	b, err := json.MarshalIndent(Envelope{Format: CurrentFormat, Registry: r}, "", "  ")
	if err != nil {
		return err
	}
	return atomicWrite(s.path, append(b, '\n'), 0o644)
}

func atomicWrite(path string, data []byte, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".restoreclock-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(mode); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}
