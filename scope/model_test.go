package scope

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"restoreclock/source"
)

func t0() time.Time { return time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC) }

// registryUnderTest:
//
//	accounts        (no deps)
//	ledger          -> accounts
//	billing         -> ledger
//	marketing       -> accounts          (unrelated to billing)
//	archive         retired              (historical only)
//
// barriers:
//
//	money    = {accounts, ledger}
//	billingx = {billing, notifications}  (notifications -> billing)
func registryUnderTest() source.Registry {
	return source.Registry{
		Generation: 7, CreatedAt: t0(),
		Components: []source.Component{
			{ID: "accounts", Kind: "accounts", Format: 2, Required: true},
			{ID: "ledger", Kind: "ledger", Format: 2, Required: true, Dependencies: []string{"accounts"}},
			{ID: "billing", Kind: "billing", Format: 2, Required: true, Dependencies: []string{"ledger"}},
			{ID: "notifications", Kind: "notify", Format: 2, Required: true, Dependencies: []string{"billing"}},
			{ID: "marketing", Kind: "marketing", Format: 2, Required: false, Dependencies: []string{"accounts"}},
			{ID: "archive", Kind: "archive", Format: 2, Required: false, Retired: true},
		},
		Barriers: []source.Barrier{
			{ID: "money", Components: []string{"accounts", "ledger"}},
			{ID: "billingx", Components: []string{"billing", "notifications"}},
		},
	}
}

func TestClosurePullsUpstreamAndWholeBarriers(t *testing.T) {
	reg := registryUnderTest()
	c, err := NewBuilder(fixedClock{t: t0()}).Compute(reg, []string{"billing"})
	if err != nil {
		t.Fatal(err)
	}
	// billing -> ledger -> accounts; barrier money pulls nothing new once
	// accounts+ledger are present; barrier billingx pulls notifications whole.
	want := []string{"accounts", "ledger", "billing", "notifications"}
	if !reflect.DeepEqual(c.Components, want) {
		t.Fatalf("components=%v want=%v", c.Components, want)
	}
	basis := map[string]Inclusion{}
	for _, inc := range c.Inclusions {
		basis[inc.Component] = inc
	}
	if basis["billing"].Basis != BasisRequested {
		t.Fatalf("billing basis=%v", basis["billing"])
	}
	if basis["ledger"].Basis != BasisDependency || basis["ledger"].Because != "billing" {
		t.Fatalf("ledger basis=%v", basis["ledger"])
	}
	if basis["accounts"].Basis != BasisDependency || basis["accounts"].Because != "ledger" {
		t.Fatalf("accounts basis=%v", basis["accounts"])
	}
	if basis["notifications"].Basis != BasisBarrier || basis["notifications"].Because != "billingx" {
		t.Fatalf("notifications basis=%v", basis["notifications"])
	}
	// The unrelated component must never be dragged into the drill.
	for _, id := range c.Components {
		if id == "marketing" {
			t.Fatal("unrelated marketing component leaked into billing closure")
		}
	}
}

func TestBarrierMembershipIsAllOrNothing(t *testing.T) {
	reg := registryUnderTest()
	// Asking only for ledger must still take accounts (dependency) and cannot
	// split the money barrier: both members are required either way.
	c, err := NewBuilder(fixedClock{t: t0()}).Compute(reg, []string{"ledger"})
	if err != nil {
		t.Fatal(err)
	}
	has := map[string]bool{}
	for _, id := range c.Components {
		has[id] = true
	}
	if !has["accounts"] || !has["ledger"] {
		t.Fatalf("money barrier split: %v", c.Components)
	}
	// billingx does not touch any member, so it stays out entirely.
	if has["billing"] || has["notifications"] {
		t.Fatalf("unrelated barrier pulled in: %v", c.Components)
	}
}

func TestBarrierExpansionReachesFixpoint(t *testing.T) {
	reg := registryUnderTest()
	// notifications -> billing -> ledger -> accounts; billingx barrier makes
	// the request symmetric, and money still has to stay whole.
	c, err := NewBuilder(fixedClock{t: t0()}).Compute(reg, []string{"notifications"})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"accounts", "ledger", "billing", "notifications"}
	if !reflect.DeepEqual(c.Components, want) {
		t.Fatalf("components=%v want=%v", c.Components, want)
	}
}

func TestRetiredComponentIsExcludedNotRestored(t *testing.T) {
	reg := registryUnderTest()
	c, err := NewBuilder(fixedClock{t: t0()}).Compute(reg, []string{"billing", "archive"})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range c.Components {
		if id == "archive" {
			t.Fatal("retired component entered a live restore closure")
		}
	}
	if len(c.Exclusions) != 1 || c.Exclusions[0].Component != "archive" || c.Exclusions[0].Code != "retired_component" {
		t.Fatalf("exclusions=%+v", c.Exclusions)
	}
}

func TestUnknownComponentIsHardError(t *testing.T) {
	reg := registryUnderTest()
	if _, err := NewBuilder(fixedClock{t: t0()}).Compute(reg, []string{"billing", "ghost"}); err == nil {
		t.Fatal("unknown component accepted")
	}
}

func TestAllRetiredRequestAndEmptyRequestFail(t *testing.T) {
	reg := registryUnderTest()
	if _, err := NewBuilder(fixedClock{t: t0()}).Compute(reg, []string{"archive"}); !errors.Is(err, ErrEmptyRequest) {
		t.Fatalf("retired-only request err=%v", err)
	}
	if _, err := NewBuilder(fixedClock{t: t0()}).Compute(reg, nil); !errors.Is(err, ErrEmptyRequest) {
		t.Fatalf("empty request err=%v", err)
	}
}

func TestClosureIdentityIsDeterministicAndOrderIndependent(t *testing.T) {
	reg := registryUnderTest()
	b := NewBuilder(fixedClock{t: t0()})
	c1, err := b.Compute(reg, []string{"billing", "accounts"})
	if err != nil {
		t.Fatal(err)
	}
	c2, err := b.Compute(reg, []string{"accounts", "billing"})
	if err != nil {
		t.Fatal(err)
	}
	if c1.ID != c2.ID || c1.ID == "" {
		t.Fatalf("closure identity not stable: %s vs %s", c1.ID, c2.ID)
	}
	if !reflect.DeepEqual(c1.Requested, []string{"accounts", "billing"}) {
		t.Fatalf("requested not normalized: %v", c1.Requested)
	}
}

type fixedClock struct{ t time.Time }

func (f fixedClock) Now() time.Time { return f.t }
