// restoreclock-migrate rewrites a v1 deployment onto v2 material: barrier
// membership from an explicit mapping, sequence and time boundaries
// re-scanned from the original entries, new evidence revisions written
// before the registry generation is switched. Re-running it resumes an
// interrupted migration; it never rewrites history.
//
// Usage:
//
//	restoreclock-migrate -data ./var -mapping migration.json
//
// The mapping file is JSON:
//
//	{
//	  "barriers": [{"id": "business", "components": ["accounts", "ledger"]}],
//	  "components": {
//	    "accounts": {"snapshot": "payloads/accounts-snap.ndjson",
//	                 "segments": ["payloads/accounts-1.ndjson"]}
//	  }
//	}
//
// Relative payload paths resolve against the mapping file's directory.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"restoreclock/evidence"
	"restoreclock/migrate"
	"restoreclock/source"
)

func main() {
	data := flag.String("data", "./var", "state root containing registry.json and evidence/")
	mappingPath := flag.String("mapping", "migration.json", "explicit barrier and original-entry mapping")
	flag.Parse()

	abs, err := filepath.Abs(*mappingPath)
	if err != nil {
		fatal(err)
	}
	b, err := os.ReadFile(abs)
	if err != nil {
		fatal(err)
	}
	var mapping migrate.Mapping
	if err := json.Unmarshal(b, &mapping); err != nil {
		fatal(fmt.Errorf("decode mapping: %w", err))
	}
	base := filepath.Dir(abs)
	resolve := func(p string) string {
		if p == "" || filepath.IsAbs(p) {
			return p
		}
		return filepath.Join(base, p)
	}
	for id, src := range mapping.Components {
		src.Snapshot = resolve(src.Snapshot)
		for i := range src.Segments {
			src.Segments[i] = resolve(src.Segments[i])
		}
		mapping.Components[id] = src
	}

	m := &migrate.Migrator{
		Registry: source.NewStore(filepath.Join(*data, "registry.json")),
		Evidence: evidence.NewStore(filepath.Join(*data, "evidence")),
	}
	report, err := m.Run(mapping)
	out, _ := json.MarshalIndent(report, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "migration failed: %v\n%s\n", err, out)
		os.Exit(1)
	}
	fmt.Println(string(out))
	for _, c := range report.Components {
		if c.DroppedCoverage != "" {
			fmt.Fprintf(os.Stderr, "warning: %s: %s\n", c.Component, c.DroppedCoverage)
		}
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "restoreclock-migrate:", err)
	os.Exit(1)
}
