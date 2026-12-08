package scope

import (
	"path/filepath"
	"testing"
)

func TestStoreRoundTripRejectsGenerationDrift(t *testing.T) {
	reg := registryUnderTest()
	c, err := NewBuilder(fixedClock{t: t0()}).Compute(reg, []string{"billing"})
	if err != nil {
		t.Fatal(err)
	}
	store := Store{Root: filepath.Join(t.TempDir(), "closures")}
	if err := store.Put(c); err != nil {
		t.Fatal(err)
	}
	// Re-putting the same freeze is idempotent.
	if err := store.Put(c); err != nil {
		t.Fatal(err)
	}
	got, err := store.Get(c.ID, reg)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != c.ID || len(got.Components) != len(c.Components) {
		t.Fatalf("round trip mismatch: %+v", got)
	}
	drifted := reg
	drifted.Generation = 8
	if _, err := store.Get(c.ID, drifted); err == nil {
		t.Fatal("closure accepted against a newer registry generation")
	}
}

func TestValidateRejectsTamperedClosure(t *testing.T) {
	reg := registryUnderTest()
	c, err := NewBuilder(fixedClock{t: t0()}).Compute(reg, []string{"billing"})
	if err != nil {
		t.Fatal(err)
	}
	store := Store{Root: filepath.Join(t.TempDir(), "closures")}
	if err := store.Put(c); err != nil {
		t.Fatal(err)
	}
	tampered := c
	tampered.Components = append(tampered.Components, "marketing")
	if err := tampered.Validate(reg); err == nil {
		t.Fatal("tampered closure passed validation")
	}
	// The stored, untouched freeze still verifies.
	if _, err := store.Get(c.ID, reg); err != nil {
		t.Fatal(err)
	}
}
