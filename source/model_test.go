package source

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func sampleRegistry() Registry {
	return Registry{Generation: 1, CreatedAt: time.Date(2026, 11, 30, 1, 2, 3, 0, time.UTC), Components: []Component{
		{ID: "catalog", Kind: "catalog", Format: 2, Dependencies: []string{"ledger"}, Required: true},
		{ID: "accounts", Kind: "accounts", Format: 2, Required: true},
		{ID: "ledger", Kind: "ledger", Format: 2, Dependencies: []string{"accounts"}, Required: true},
	}, Barriers: []Barrier{{ID: "business-tx", Components: []string{"accounts", "ledger", "catalog"}}}}
}

func TestRestoreOrderAndIdentityAreDeterministic(t *testing.T) {
	r := sampleRegistry()
	order, err := r.RestoreOrder()
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"accounts", "ledger", "catalog"}
	if !reflect.DeepEqual(order, want) {
		t.Fatalf("order=%v want=%v", order, want)
	}
	id1, err := r.Identity()
	if err != nil {
		t.Fatal(err)
	}
	r.Components[0], r.Components[2] = r.Components[2], r.Components[0]
	id2, err := r.Identity()
	if err != nil {
		t.Fatal(err)
	}
	if id1 != id2 {
		t.Fatalf("identity depends on component order: %s %s", id1, id2)
	}
}

func TestRejectCycleAndInactiveDependency(t *testing.T) {
	r := sampleRegistry()
	r.Components[0].Dependencies = []string{"ledger"}
	r.Components[1].Dependencies = []string{"catalog"}
	if err := r.Validate(); err == nil {
		t.Fatal("cycle accepted")
	}
	r = sampleRegistry()
	r.Components[1].Retired = true
	if err := r.Validate(); err == nil {
		t.Fatal("active dependency on retired component accepted")
	}
}

func TestStoreGenerationConflictAndLegacyRoundTrip(t *testing.T) {
	dir := t.TempDir()
	store := NewStore(filepath.Join(dir, "registry.json"))
	r := sampleRegistry()
	if err := store.Put(0, r); err != nil {
		t.Fatal(err)
	}
	r.Generation = 2
	if err := store.Put(0, r); !errors.Is(err, ErrGenerationConflict) {
		t.Fatalf("got %v", err)
	}
	b, err := EncodeLegacyV1(sampleRegistry())
	if err != nil {
		t.Fatal(err)
	}
	legacyPath := filepath.Join(dir, "legacy.json")
	if err = os.WriteFile(legacyPath, b, 0o644); err != nil {
		t.Fatal(err)
	}
	loaded, err := NewStore(legacyPath).Load()
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Generation != 1 || len(loaded.Components) != 3 {
		t.Fatalf("unexpected legacy result: %+v", loaded)
	}
	if len(loaded.Barriers) != 0 {
		t.Fatal("v1 must not invent barrier metadata")
	}
}

func TestDiffPropagatesDownstreamImpact(t *testing.T) {
	before := sampleRegistry()
	after := before
	after.Generation = 2
	after.Components = append([]Component(nil), before.Components...)
	for i := range after.Components {
		if after.Components[i].ID == "accounts" {
			after.Components[i].Format = 1
		}
	}
	changes, err := Diff(before, after)
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) != 1 {
		t.Fatalf("changes=%+v", changes)
	}
	if changes[0].Component != "accounts" || !reflect.DeepEqual(changes[0].Affected, []string{"catalog", "ledger"}) {
		t.Fatalf("change=%+v", changes[0])
	}
}
