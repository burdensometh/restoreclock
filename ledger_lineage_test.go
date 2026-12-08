package restoreclock_test

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"restoreclock/evidence"
	"restoreclock/planner"
)

// TestRebuildLedgerIndexPreservesPlanIdentity 证明：把 Store 写入的修订账
// 的派生 latest 指针全部删除后重建，规划出的计划 ID 与证据身份映射保持
// 不变——重建索引只动派生索引，不改变计划身份。
func TestRebuildLedgerIndexPreservesPlanIdentity(t *testing.T) {
	root := t.TempDir()
	reg, all, t2 := buildFixture(t, root)
	ids := reg.ActiveIDs()

	store := evidence.NewStore(filepath.Join(root, "evidence-store"))
	for _, id := range ids {
		if err := store.Put(0, all[id]); err != nil {
			t.Fatalf("seed store for %s: %v", id, err)
		}
	}
	builder := planner.New(&fixedClock{t: t2})

	fromMemory, err := builder.Build(reg, all)
	if err != nil {
		t.Fatal(err)
	}
	fromStore, err := store.LatestAll(ids)
	if err != nil {
		t.Fatal(err)
	}
	plan1, err := builder.Build(reg, fromStore)
	if err != nil {
		t.Fatal(err)
	}
	if plan1.ID != fromMemory.ID {
		t.Fatalf("ledger round-trip changed plan identity: store=%s memory=%s", plan1.ID, fromMemory.ID)
	}

	// 模拟索引丢失：删除全部 latest 指针。
	for _, id := range ids {
		if err := os.Remove(filepath.Join(root, "evidence-store", id, "latest.json")); err != nil {
			t.Fatal(err)
		}
	}
	// Inspect 是只读的，不得重建指针。
	rep, err := store.Inspect(ids)
	if err != nil || rep.HasBreaks() {
		t.Fatalf("inspect after pointer loss: err=%v rep=%+v", err, rep)
	}
	for _, id := range ids {
		if _, err := os.Stat(filepath.Join(root, "evidence-store", id, "latest.json")); !os.IsNotExist(err) {
			t.Fatal("Inspect must not write the latest index")
		}
	}

	rep, err = store.RebuildIndex(ids...)
	if err != nil || rep.HasBreaks() {
		t.Fatalf("rebuild index: err=%v rep=%+v", err, rep)
	}
	for _, cr := range rep.Components {
		if !cr.PointerOK || cr.Head == nil {
			t.Fatalf("component %s pointer not rebuilt: %+v", cr.ComponentID, cr)
		}
	}

	fromRebuilt, err := store.LatestAll(ids)
	if err != nil {
		t.Fatal(err)
	}
	plan2, err := builder.Build(reg, fromRebuilt)
	if err != nil {
		t.Fatal(err)
	}
	if plan2.ID != plan1.ID {
		t.Fatalf("rebuild changed plan identity: before=%s after=%s", plan1.ID, plan2.ID)
	}
	if !reflect.DeepEqual(plan2.EvidenceIdentities, plan1.EvidenceIdentities) {
		t.Fatalf("evidence identities changed by rebuild:\n%v\n%v", plan1.EvidenceIdentities, plan2.EvidenceIdentities)
	}

	// 计划仓库仍按同一身份存取。
	planStore := planner.Store{Root: filepath.Join(root, "plans")}
	if err := planStore.Put(plan1); err != nil {
		t.Fatal(err)
	}
	got, err := planStore.Get(plan1.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != plan1.ID || !reflect.DeepEqual(got.EvidenceIdentities, plan1.EvidenceIdentities) {
		t.Fatal("stored plan does not round-trip with same identity")
	}
}

// TestLegacyNumberedDirectoriesRemainReadableAndStable 验证旧版编号目录
// 原位兼容读取、重建指针不改动旧文件，且计划身份与直接使用内存证据一致。
func TestLegacyNumberedDirectoriesRemainReadableAndStable(t *testing.T) {
	root := t.TempDir()
	reg, all, t2 := buildFixture(t, root)
	ids := reg.ActiveIDs()
	storeRoot := filepath.Join(root, "legacy-evidence")
	checksums := map[string]string{}

	for _, id := range ids {
		dir := filepath.Join(storeRoot, id)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		b, err := json.MarshalIndent(all[id], "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		b = append(b, '\n')
		path := filepath.Join(dir, "00000000000000000001.json")
		if err := os.WriteFile(path, b, 0o644); err != nil {
			t.Fatal(err)
		}
		checksums[id] = evidence.DigestBytes(b)
	}

	store := evidence.NewStore(storeRoot)
	builder := planner.New(&fixedClock{t: t2})
	memoryPlan, err := builder.Build(reg, all)
	if err != nil {
		t.Fatal(err)
	}
	before, err := store.LatestAll(ids)
	if err != nil {
		t.Fatalf("legacy directories not readable in place: %v", err)
	}
	planBefore, err := builder.Build(reg, before)
	if err != nil {
		t.Fatal(err)
	}
	if planBefore.ID != memoryPlan.ID {
		t.Fatalf("legacy read changed plan identity: legacy=%s memory=%s", planBefore.ID, memoryPlan.ID)
	}

	rep, err := store.RebuildIndex()
	if err != nil || rep.HasBreaks() {
		t.Fatalf("rebuild over legacy dirs: err=%v rep=%+v", err, rep)
	}
	for _, id := range ids {
		ptrBytes, err := os.ReadFile(filepath.Join(storeRoot, id, "latest.json"))
		if err != nil {
			t.Fatal(err)
		}
		var ptr evidence.LatestPointer
		if err := json.Unmarshal(ptrBytes, &ptr); err != nil {
			t.Fatal(err)
		}
		if ptr.RecordKind != evidence.KindLegacy || ptr.Digest != checksums[id] {
			t.Fatalf("legacy pointer for %s wrong: %+v", id, ptr)
		}
		b, err := os.ReadFile(filepath.Join(storeRoot, id, "00000000000000000001.json"))
		if err != nil {
			t.Fatal(err)
		}
		if evidence.DigestBytes(b) != checksums[id] {
			t.Fatalf("legacy file for %s was modified by rebuild", id)
		}
	}

	after, err := store.LatestAll(ids)
	if err != nil {
		t.Fatal(err)
	}
	planAfter, err := builder.Build(reg, after)
	if err != nil {
		t.Fatal(err)
	}
	if planAfter.ID != planBefore.ID {
		t.Fatalf("rebuild over legacy changed plan id: %s -> %s", planBefore.ID, planAfter.ID)
	}
}

// TestChainBreakIsolatesComponentInPlanning 验证一个组件的账损坏只隔离
// 该组件：批量读取返回其他组件健康证据，规划得到带首个断点详情的
// NoCommonCut，而不是整体崩溃。
func TestChainBreakIsolatesComponentInPlanning(t *testing.T) {
	root := t.TempDir()
	reg, all, t2 := buildFixture(t, root)
	ids := reg.ActiveIDs()
	store := evidence.NewStore(filepath.Join(root, "ev"))
	for _, id := range ids {
		if err := store.Put(0, all[id]); err != nil {
			t.Fatal(err)
		}
	}

	corruptPath := filepath.Join(root, "ev", "accounts", "ledger", "00000000000000000001.json")
	if err := os.WriteFile(corruptPath, []byte("corrupt-record"), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := store.LatestAll(ids); !errors.Is(err, evidence.ErrChainBreak) {
		t.Fatalf("LatestAll must surface chain break sentinel, got %v", err)
	}

	healthy, broken, err := store.LatestAllChecked(ids)
	if err != nil {
		t.Fatal(err)
	}
	if len(healthy) != 2 {
		t.Fatalf("healthy components=%d want 2", len(healthy))
	}
	for _, id := range []string{"ledger", "catalog"} {
		if _, ok := healthy[id]; !ok {
			t.Fatalf("component %s wrongly isolated", id)
		}
	}
	bp, ok := broken["accounts"]
	if !ok || bp.Code != "corrupt_json" || bp.Position != 1 {
		t.Fatalf("accounts break not isolated with first breakpoint: %+v ok=%v", broken, ok)
	}

	issues := map[string]planner.EvidenceIssue{}
	for id, b := range broken {
		issues[id] = planner.EvidenceIssue{Code: "evidence_chain_broken", Detail: b.Error()}
	}
	_, err = planner.New(&fixedClock{t: t2}).BuildWithIssues(reg, healthy, issues)
	var noCut *planner.NoCommonCut
	if !errors.As(err, &noCut) {
		t.Fatalf("expected NoCommonCut, got %T %v", err, err)
	}
	found := false
	for _, r := range noCut.Reasons {
		if r.Component == "accounts" && r.Code == "evidence_chain_broken" && strings.Contains(r.Detail, "corrupt_json") {
			found = true
		}
	}
	if !found {
		t.Fatalf("NoCommonCut missing accounts chain-break reason: %+v", noCut.Reasons)
	}
}
