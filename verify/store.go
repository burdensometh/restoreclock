package verify

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

type Store struct{ Root string }

func (s Store) Put(r Report) error {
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
	if old, err := os.ReadFile(path); err == nil {
		if string(old) == string(append(b, '\n')) {
			return nil
		}
		return fmt.Errorf("report identity collision")
	}
	f, err := os.CreateTemp(dir, ".report-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if _, err = f.Write(append(b, '\n')); err != nil {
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
