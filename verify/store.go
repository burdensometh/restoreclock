package verify

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// Store owns immutable verification reports and the per-run attempt ledgers
// under Root:
//
//	<Root>/<run_id>/<report_id>.json   immutable content-addressed reports
//	<Root>/<run_id>/attempts.json      append-only attempt ledger
type Store struct {
	Root string
	mu   sync.Mutex
}

func (s *Store) Put(r Report) error {
	if r.ID == "" {
		return fmt.Errorf("report id is empty")
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Join(s.Root, r.RunID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	path := filepath.Join(dir, r.ID+".json")
	s.mu.Lock()
	defer s.mu.Unlock()
	if old, err := os.ReadFile(path); err == nil {
		if string(old) == string(append(b, '\n')) {
			return nil
		}
		return fmt.Errorf("report identity collision")
	} else if !os.IsNotExist(err) {
		return err
	}
	return writeAtomic(path, append(b, '\n'))
}

// LoadReport reads one immutable report by its content identity.
func (s *Store) LoadReport(runID, reportID string) (Report, error) {
	b, err := os.ReadFile(filepath.Join(s.Root, runID, reportID+".json"))
	if err != nil {
		return Report{}, err
	}
	var r Report
	if err := json.Unmarshal(b, &r); err != nil {
		return Report{}, err
	}
	return r, nil
}

func writeAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".report-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if _, err = f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(name, path)
}
