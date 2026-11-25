package source

import (
	"encoding/json"
	"fmt"
	"sort"
	"time"
)

type LegacyComponentV1 struct {
	Name     string   `json:"name"`
	Driver   string   `json:"driver"`
	Requires []string `json:"requires,omitempty"`
}

type LegacyRegistryV1 struct {
	Format     int                 `json:"format"`
	Generation uint64              `json:"generation"`
	Created    string              `json:"created"`
	Components []LegacyComponentV1 `json:"components"`
}

func EncodeLegacyV1(r Registry) ([]byte, error) {
	if err := r.Validate(); err != nil {
		return nil, err
	}
	old := LegacyRegistryV1{Format: 1, Generation: r.Generation, Created: r.CreatedAt.UTC().Format(time.RFC3339Nano)}
	for _, c := range r.Components {
		if c.Retired {
			continue
		}
		deps := append([]string(nil), c.Dependencies...)
		sort.Strings(deps)
		old.Components = append(old.Components, LegacyComponentV1{Name: c.ID, Driver: c.Kind, Requires: deps})
	}
	sort.Slice(old.Components, func(i, j int) bool { return old.Components[i].Name < old.Components[j].Name })
	b, err := json.MarshalIndent(old, "", "  ")
	return append(b, '\n'), err
}

func DecodeLegacyV1(b []byte) (Registry, error) {
	var old LegacyRegistryV1
	if err := json.Unmarshal(b, &old); err != nil {
		return Registry{}, fmt.Errorf("decode legacy registry: %w", err)
	}
	if old.Format != 1 {
		return Registry{}, fmt.Errorf("not registry v1: %d", old.Format)
	}
	created, err := time.Parse(time.RFC3339Nano, old.Created)
	if err != nil {
		return Registry{}, fmt.Errorf("legacy created time: %w", err)
	}
	r := Registry{Generation: old.Generation, CreatedAt: created}
	for _, c := range old.Components {
		r.Components = append(r.Components, Component{
			ID: c.Name, Kind: c.Driver, Format: 1, Dependencies: append([]string(nil), c.Requires...), Required: true,
		})
	}
	if err := r.Validate(); err != nil {
		return Registry{}, err
	}
	return r, nil
}
