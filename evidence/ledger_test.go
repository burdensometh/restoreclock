package evidence

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// ledgerRevisionEvidence builds a structurally valid revision with fresh
// payload bytes so the store's payload digest recheck passes.
func ledgerRevisionEvidence(t *testing.T, dir, id string, rev uint64) ComponentEvidence {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(rev) * time.Hour)
	segAt := base.Add(time.Minute)
	snap := []byte(fmt.Sprintf("{\"seq\":1,\"at\":%q,\"key\":\"s\"}\n", base.Format(time.RFC3339Nano)))
	seg := []byte(fmt.Sprintf("{\"seq\":2,\"at\":%q,\"key\":\"l\"}\n", segAt.Format(time.RFC3339Nano)))
	sp := filepath.Join(dir, fmt.Sprintf("%s-rev%d-snap.ndjson", id, rev))
	lp := filepath.Join(dir, fmt.Sprintf("%s-rev%d-log.ndjson", id, rev))
	if err := os.WriteFile(sp, snap, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(lp, seg, 0o644); err != nil {
		t.Fatal(err)
	}
	return ComponentEvidence{
		ComponentID: id, RegistryGeneration: 1, Revision: rev, CollectedAt: segAt,
		Snapshot: Snapshot{ID: fmt.Sprintf("%s-snap-%d", id, rev), ComponentID: id, Generation: 1, At: base, LastSeq: 1, Digest: DigestBytes(snap), Path: sp, Format: 2},
		Segments: []Segment{{ID: fmt.Sprintf("%s-seg-%d", id, rev), ComponentID: id, Generation: 1, From: base, Through: segAt, FirstSeq: 2, LastSeq: 2, Digest: DigestBytes(seg), Path: lp, Format: 2}},
	}
}

func verifyEntryDigest(t *testing.T, en Entry) {
	t.Helper()
	if !en.DigestVerified() {
		t.Fatalf("entry %d record digest not self-consistent", en.Seq)
	}
}

func TestLedgerAppendBindsPredecessorOperationAndReason(t *testing.T) {
	root := t.TempDir()
	payloads := filepath.Join(root, "payloads")
	store := NewStore(filepath.Join(root, "ev"))

	e1 := ledgerRevisionEvidence(t, payloads, "accounts", 1)
	en1, err := store.Append(AppendRequest{ExpectedRevision: 0, Evidence: e1, Operation: OpReplace, Reason: "batch-1 ingest", BatchID: "batch-1", Source: "unit-test"})
	if err != nil {
		t.Fatal(err)
	}
	if en1.Seq != 1 || en1.PrevDigest != GenesisPrevDigest || en1.RecordDigest == "" {
		t.Fatalf("unexpected first entry: %+v", en1)
	}
	verifyEntryDigest(t, *en1)

	e2 := ledgerRevisionEvidence(t, payloads, "accounts", 2)
	en2, err := store.Append(AppendRequest{ExpectedRevision: 1, Evidence: e2, Operation: OpReplace, Reason: "batch-2 replacement", BatchID: "batch-2"})
	if err != nil {
		t.Fatal(err)
	}
	if en2.Seq != 2 || en2.PrevDigest != en1.RecordDigest {
		t.Fatalf("chain link wrong: prev=%s want=%s", en2.PrevDigest, en1.RecordDigest)
	}
	verifyEntryDigest(t, *en2)

	entries, err := store.Ledger("accounts")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("ledger entries=%d", len(entries))
	}
	if entries[1].PrevDigest != entries[0].RecordDigest {
		t.Fatal("Ledger returned chain not linked")
	}
	if entries[0].Operation != OpReplace || entries[0].Reason != "batch-1 ingest" || entries[0].BatchID != "batch-1" {
		t.Fatalf("provenance fields missing: %+v", entries[0])
	}

	ptrBytes, err := os.ReadFile(filepath.Join(root, "ev", "accounts", latestFileName))
	if err != nil {
		t.Fatal(err)
	}
	var ptr LatestPointer
	if err := json.Unmarshal(ptrBytes, &ptr); err != nil {
		t.Fatal(err)
	}
	if ptr.RecordKind != KindLedger || ptr.Seq != 2 || ptr.Digest != en2.RecordDigest || ptr.EvidenceRevision != 2 {
		t.Fatalf("latest pointer does not name committed head: %+v", ptr)
	}

	latest, err := store.Latest("accounts")
	if err != nil {
		t.Fatal(err)
	}
	if latest.Revision != 2 {
		t.Fatalf("latest revision=%d", latest.Revision)
	}
	gotID, err := latest.Identity()
	if err != nil {
		t.Fatal(err)
	}
	wantID, _ := e2.Identity()
	if gotID != wantID {
		t.Fatalf("ledger round-trip changed evidence identity: %s != %s", gotID, wantID)
	}

	for _, p := range []string{
		filepath.Join(root, "ev", "accounts", ledgerDirName, "00000000000000000001.json"),
		filepath.Join(root, "ev", "accounts", ledgerDirName, "00000000000000000002.json"),
	} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("committed record missing: %v", err)
		}
	}
}

func TestLedgerConflictAndDigestFailureLeaveHeadCommitted(t *testing.T) {
	root := t.TempDir()
	payloads := filepath.Join(root, "payloads")
	store := NewStore(filepath.Join(root, "ev"))
	e1 := ledgerRevisionEvidence(t, payloads, "accounts", 1)
	if err := store.Put(0, e1); err != nil {
		t.Fatal(err)
	}

	e2 := ledgerRevisionEvidence(t, payloads, "accounts", 2)
	if err := store.Put(0, e2); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("expected revision conflict, got %v", err)
	}

	// Tamper the payload bytes that revision 2 references; the append must be
	// rejected by the payload digest check and no record/pointer move.
	if err := os.WriteFile(e2.Snapshot.Path, []byte("tampered"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(1, e2); !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("expected digest mismatch, got %v", err)
	}

	latest, err := store.Latest("accounts")
	if err != nil {
		t.Fatal(err)
	}
	if latest.Revision != 1 {
		t.Fatalf("head moved to revision %d after failed appends", latest.Revision)
	}
	entries, _ := store.Ledger("accounts")
	if len(entries) != 1 {
		t.Fatalf("failed append created %d entries", len(entries))
	}
	rep, err := store.Inspect([]string{"accounts"})
	if err != nil {
		t.Fatal(err)
	}
	if !rep.Components[0].PointerOK || rep.Components[0].FirstBreak != nil {
		t.Fatalf("healthy head report wrong: %+v", rep.Components[0])
	}
}

func TestLegacyNumberedDirectoryReadInPlaceAndChained(t *testing.T) {
	root := t.TempDir()
	payloads := filepath.Join(root, "payloads")
	storeRoot := filepath.Join(root, "ev")
	id := "legacy-comp"
	e1 := ledgerRevisionEvidence(t, payloads, id, 1)

	// Simulate a baseline-era directory: one numbered raw evidence file.
	dir := filepath.Join(storeRoot, safe(id))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	legacyPath := filepath.Join(dir, "00000000000000000001.json")
	raw, err := json.MarshalIndent(e1, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	if err := os.WriteFile(legacyPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	legacyChecksum := DigestBytes(raw)

	store := NewStore(storeRoot)
	latest, err := store.Latest(id)
	if err != nil {
		t.Fatalf("legacy directory not readable in place: %v", err)
	}
	wantID, _ := e1.Identity()
	gotID, _ := latest.Identity()
	if gotID != wantID {
		t.Fatalf("legacy identity changed: %s != %s", gotID, wantID)
	}

	rep, err := store.Inspect([]string{id})
	if err != nil {
		t.Fatal(err)
	}
	cr := rep.Components[0]
	if !cr.Exists || !cr.Healthy || len(cr.Nodes) != 1 || cr.Nodes[0].Kind != KindLegacy || cr.Head.Digest != legacyChecksum {
		t.Fatalf("legacy report wrong: %+v", cr)
	}
	if cr.Pointer != nil {
		t.Fatal("legacy-only directory should have no pointer before rebuild")
	}

	// Rebuild creates the derived pointer pointing at the legacy record; the
	// old file must remain byte-identical (in-place compatibility).
	rep, err = store.RebuildIndex(id)
	if err != nil {
		t.Fatal(err)
	}
	cr = rep.Components[0]
	if !cr.PointerOK || cr.Pointer.RecordKind != KindLegacy || cr.Pointer.Digest != legacyChecksum {
		t.Fatalf("rebuilt pointer wrong: %+v", cr.Pointer)
	}
	after, err := os.ReadFile(legacyPath)
	if err != nil {
		t.Fatal(err)
	}
	if DigestBytes(after) != legacyChecksum {
		t.Fatal("legacy file was rewritten by index rebuild")
	}

	// A new ledger revision chains to the legacy tip's content digest.
	e2 := ledgerRevisionEvidence(t, payloads, id, 2)
	en2, err := store.Append(AppendRequest{ExpectedRevision: 1, Evidence: e2, Operation: OpReplace, Reason: "first ledger revision after legacy"})
	if err != nil {
		t.Fatal(err)
	}
	if en2.Seq != 1 {
		t.Fatalf("ledger seq should restart at 1 in ledger/ subdir, got %d", en2.Seq)
	}
	if en2.PrevDigest != legacyChecksum {
		t.Fatalf("new record not anchored to legacy tip: prev=%s legacy=%s", en2.PrevDigest, legacyChecksum)
	}

	rep, _ = store.Inspect([]string{id})
	cr = rep.Components[0]
	if cr.FirstBreak != nil || !cr.Healthy || len(cr.Nodes) != 2 {
		t.Fatalf("mixed chain report wrong: %+v", cr)
	}
	if cr.Nodes[0].Kind != KindLegacy || cr.Nodes[1].Kind != KindLedger || cr.Head.Digest != en2.RecordDigest {
		t.Fatalf("unified chain order/head wrong: %+v", cr.Nodes)
	}
	if cr.Pointer.RecordKind != KindLedger || cr.Pointer.Seq != 1 {
		t.Fatalf("pointer did not advance to ledger head: %+v", cr.Pointer)
	}

	// Rebuild is idempotent and never rewrites evidence.
	if _, err := store.RebuildIndex(id); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(legacyPath); DigestBytes(b) != legacyChecksum {
		t.Fatal("legacy file changed after second rebuild")
	}
}

func TestChainCorruptionFirstBreakIsolation(t *testing.T) {
	root := t.TempDir()
	payloads := filepath.Join(root, "payloads")
	store := NewStore(filepath.Join(root, "ev"))
	ids := []string{"accounts", "ledger", "catalog"}
	for _, id := range ids {
		e1 := ledgerRevisionEvidence(t, payloads, id, 1)
		if err := store.Put(0, e1); err != nil {
			t.Fatal(err)
		}
		e2 := ledgerRevisionEvidence(t, payloads, id, 2)
		if err := store.Put(1, e2); err != nil {
			t.Fatal(err)
		}
	}

	bad := filepath.Join(root, "ev", "accounts", ledgerDirName, "00000000000000000002.json")
	if err := os.WriteFile(bad, []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}

	_, err := store.Latest("accounts")
	var cb *ChainBreakError
	if !errors.As(err, &cb) {
		t.Fatalf("expected *ChainBreakError, got %T %v", err, err)
	}
	if !errors.Is(err, ErrChainBreak) {
		t.Fatal("ChainBreakError must unwrap to ErrChainBreak sentinel")
	}
	bp := cb.Break
	if bp.Code != "corrupt_json" || bp.Kind != KindLedger || bp.Seq != 2 || bp.Position != 2 {
		t.Fatalf("first breakpoint wrong: %+v", bp)
	}
	if !strings.Contains(bp.Path, "ledger/00000000000000000002.json") {
		t.Fatalf("break path does not identify record: %s", bp.Path)
	}
	if !strings.Contains(err.Error(), "accounts") {
		t.Fatalf("error should name isolated component: %v", err)
	}

	if l, err := store.Latest("ledger"); err != nil || l.Revision != 2 {
		t.Fatalf("sibling component must stay readable: rev=%d err=%v", l.Revision, err)
	}
	if c, err := store.Latest("catalog"); err != nil || c.Revision != 2 {
		t.Fatalf("sibling component must stay readable: rev=%d err=%v", c.Revision, err)
	}

	rep, err := store.Inspect(ids)
	if err != nil {
		t.Fatal(err)
	}
	if !rep.HasBreaks() || rep.Break("accounts") == nil || rep.Break("ledger") != nil || rep.Break("catalog") != nil {
		t.Fatalf("report isolation wrong: %+v", rep)
	}
	for _, cr := range rep.Components {
		if cr.ComponentID == "accounts" {
			if cr.Healthy || cr.FirstBreak == nil {
				t.Fatal("accounts should be unhealthy with first break")
			}
		} else if !cr.Healthy || cr.FirstBreak != nil {
			t.Fatalf("%s should be healthy: %+v", cr.ComponentID, cr)
		}
	}

	healthy, broken, err := store.LatestAllChecked(ids)
	if err != nil {
		t.Fatal(err)
	}
	if len(healthy) != 2 || broken["accounts"] == nil || len(broken) != 1 {
		t.Fatalf("checked read isolation wrong: healthy=%d broken=%v", len(healthy), broken)
	}

	// Rebuild must not repoint the isolated component at the broken record,
	// while healthy components get rebuilt pointers.
	rep, err = store.RebuildIndex(ids...)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Break("accounts") == nil {
		t.Fatal("rebuild report lost the first break")
	}
	accReport := rep.Components[0]
	if accReport.PointerOK {
		t.Fatal("isolated component pointer must not be accepted as healthy")
	}
	for _, id := range []string{"ledger", "catalog"} {
		cr := rep.Break(id)
		_ = cr
		var rc ComponentReport
		for _, c := range rep.Components {
			if c.ComponentID == id {
				rc = c
			}
		}
		if !rc.PointerOK || rc.Head == nil {
			t.Fatalf("healthy component %s pointer not rebuilt: %+v", id, rc)
		}
	}
}

func TestRecordDigestTamperReportsMismatch(t *testing.T) {
	root := t.TempDir()
	payloads := filepath.Join(root, "payloads")
	store := NewStore(filepath.Join(root, "ev"))
	e1 := ledgerRevisionEvidence(t, payloads, "accounts", 1)
	if _, err := store.Append(AppendRequest{ExpectedRevision: 0, Evidence: e1, Operation: OpReplace, Reason: "keep"}); err != nil {
		t.Fatal(err)
	}
	e2 := ledgerRevisionEvidence(t, payloads, "accounts", 2)
	if _, err := store.Append(AppendRequest{ExpectedRevision: 1, Evidence: e2, Operation: OpReplace, Reason: "original reason"}); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(root, "ev", "accounts", ledgerDirName, "00000000000000000002.json")
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	tampered := strings.Replace(string(b), `"reason": "original reason"`, `"reason": "tampered reason"`, 1)
	if tampered == string(b) {
		t.Fatal("test setup: reason line not found")
	}
	if err := os.WriteFile(p, []byte(tampered), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = store.Latest("accounts")
	var cb *ChainBreakError
	if !errors.As(err, &cb) || cb.Break.Code != "record_digest_mismatch" || cb.Break.Position != 2 {
		t.Fatalf("expected record_digest_mismatch at 2, got %v", err)
	}
}

func TestBrokenPrevLinkReportsFirstBreakWithExpectedActual(t *testing.T) {
	root := t.TempDir()
	payloads := filepath.Join(root, "payloads")
	store := NewStore(filepath.Join(root, "ev"))
	e1 := ledgerRevisionEvidence(t, payloads, "accounts", 1)
	en1, err := store.Append(AppendRequest{ExpectedRevision: 0, Evidence: e1, Operation: OpReplace})
	if err != nil {
		t.Fatal(err)
	}
	e2 := ledgerRevisionEvidence(t, payloads, "accounts", 2)
	en2, err := store.Append(AppendRequest{ExpectedRevision: 1, Evidence: e2, Operation: OpReplace})
	if err != nil {
		t.Fatal(err)
	}
	// Rewrite entry 2 with a wrong predecessor but a freshly sealed self
	// digest, so the failure is precisely the link, not the record seal.
	en2.PrevDigest = "deadbeef"
	if err := en2.Seal(); err != nil {
		t.Fatal(err)
	}
	b, _ := json.MarshalIndent(en2, "", "  ")
	p := filepath.Join(root, "ev", "accounts", ledgerDirName, "00000000000000000002.json")
	if err := os.WriteFile(p, append(b, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = store.Latest("accounts")
	var cb *ChainBreakError
	if !errors.As(err, &cb) {
		t.Fatalf("expected chain break, got %v", err)
	}
	if cb.Break.Code != "prev_link_mismatch" || cb.Break.Expected != en1.RecordDigest || cb.Break.Actual != "deadbeef" {
		t.Fatalf("link breakpoint wrong: %+v", cb.Break)
	}
}

func TestUncommittedTempFilesAreNeverHead(t *testing.T) {
	root := t.TempDir()
	payloads := filepath.Join(root, "payloads")
	store := NewStore(filepath.Join(root, "ev"))
	e1 := ledgerRevisionEvidence(t, payloads, "accounts", 1)
	if err := store.Put(0, e1); err != nil {
		t.Fatal(err)
	}
	ld := filepath.Join(root, "ev", "accounts", ledgerDirName)
	for _, name := range []string{".evidence-crash-0001", ".ledger-tmp-9", "partial-00000000000000000002.json.tmp", ".00000000000000000002.json"} {
		if err := os.WriteFile(filepath.Join(ld, name), []byte("partial"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	latest, err := store.Latest("accounts")
	if err != nil {
		t.Fatal(err)
	}
	if latest.Revision != 1 {
		t.Fatalf("temp/partial file became head: rev=%d", latest.Revision)
	}
	entries, err := store.Ledger("accounts")
	if err != nil || len(entries) != 1 {
		t.Fatalf("ledger=%d err=%v", len(entries), err)
	}
}

func TestRevokeAppendsOperationRecordWithReason(t *testing.T) {
	root := t.TempDir()
	payloads := filepath.Join(root, "payloads")
	store := NewStore(filepath.Join(root, "ev"))
	e1 := ledgerRevisionEvidence(t, payloads, "accounts", 1)
	if err := store.Put(0, e1); err != nil {
		t.Fatal(err)
	}
	revoked, err := store.Revoke("accounts", 1, "payload batch failed audit")
	if err != nil {
		t.Fatal(err)
	}
	if revoked.Revision != 2 || !revoked.Revoked || revoked.RevokeReason != "payload batch failed audit" {
		t.Fatalf("revoked evidence wrong: %+v", revoked)
	}
	entries, err := store.Ledger("accounts")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("revoke did not append a record: %d", len(entries))
	}
	if entries[1].Operation != OpRevoke || entries[1].Reason != "payload batch failed audit" {
		t.Fatalf("revoke record not bound to operation/reason: %+v", entries[1])
	}
	if entries[1].PrevDigest != entries[0].RecordDigest {
		t.Fatal("revoke record is not linked to replacement record")
	}
	latest, err := store.Latest("accounts")
	if err != nil {
		t.Fatal(err)
	}
	if !latest.Revoked || latest.Revision != 2 {
		t.Fatalf("latest is not the revoked revision: %+v", latest)
	}
	// Optimistic concurrency: stale expected revision is rejected.
	if _, err := store.Revoke("accounts", 1, "again"); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("stale revoke expected conflict, got %v", err)
	}
}
