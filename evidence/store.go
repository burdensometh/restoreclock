package evidence

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

var (
	ErrRevisionConflict = errors.New("evidence revision conflict")
	ErrDigestMismatch   = errors.New("evidence payload digest mismatch")
)

// Store 是基于追加式修订账的证据存储。所有修订写入都追加为带前驱摘要的
// Entry，latest 指针只在记录提交后发布；旧版编号文件原位保持可读。
type Store struct {
	root string
	mu   sync.RWMutex
}

func NewStore(root string) *Store { return &Store{root: root} }

// Put 是兼容基线的修订发布入口：以 OpReplace 追加一条账记录。expected 为
// 调用方看到的当前修订号（首次为 0），e.Revision 必须为 current+1。
func (s *Store) Put(expected uint64, e ComponentEvidence) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.appendLocked(AppendRequest{
		ExpectedRevision: expected,
		Evidence:         e,
		Operation:        OpReplace,
		Reason:           "evidence replacement published via Put",
		Source:           "evidence.Store.Put",
	})
	return err
}

// Append 是修订账的富写入入口：调用方必须提供操作与原因，可绑定批次来源
// （BatchID，通常是幂等键/采集批次）与请求摘要。
func (s *Store) Append(req AppendRequest) (*Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appendLocked(req)
}

func (s *Store) appendLocked(req AppendRequest) (*Entry, error) {
	e := req.Evidence
	if req.Operation == "" {
		req.Operation = OpReplace
	}
	if req.Operation != OpReplace && req.Operation != OpRevoke {
		return nil, fmt.Errorf("unsupported evidence ledger operation %q", req.Operation)
	}
	// 结构校验先于一切状态判断，与基线 Put 的顺序一致。
	if err := e.Validate(); err != nil {
		return nil, err
	}
	sc := s.scanComponent(e.ComponentID)
	if sc.report.FirstBreak != nil {
		// 谱系已损坏/断链：拒绝继续追加，避免把新记录接到不可验证的链上。
		return nil, &ChainBreakError{Break: *sc.report.FirstBreak}
	}
	curRev := uint64(0)
	prevDigest := GenesisPrevDigest
	if sc.headEvidence != nil {
		curRev = sc.headEvidence.Revision
		if sc.report.Head != nil {
			prevDigest = sc.report.Head.Digest
		}
	}
	if req.ExpectedRevision != curRev || e.Revision != curRev+1 {
		return nil, fmt.Errorf("%w: current=%d expected=%d next=%d", ErrRevisionConflict, curRev, req.ExpectedRevision, e.Revision)
	}
	// 入库存取字节摘要校验沿用基线：替换发布必须确认引用的载荷字节未变。
	// 撤销是对既有修订的标记副本，不重新校验外部载荷（与基线 Revoke 一致）。
	if req.Operation == OpReplace {
		if err := s.verifyPayloads(e); err != nil {
			return nil, err
		}
	}
	seq := uint64(0)
	for i := range sc.report.Nodes {
		if sc.report.Nodes[i].Kind == KindLedger && sc.report.Nodes[i].Seq > seq {
			seq = sc.report.Nodes[i].Seq
		}
	}
	seq++
	committedAt := req.CommittedAt
	if committedAt.IsZero() {
		committedAt = time.Now().UTC()
	}
	entry := &Entry{
		Format:        LedgerEntryFormat,
		Seq:           seq,
		ComponentID:   e.ComponentID,
		Operation:     req.Operation,
		Reason:        req.Reason,
		BatchID:       req.BatchID,
		Source:        req.Source,
		Actor:         req.Actor,
		RequestDigest: req.RequestDigest,
		PrevDigest:    prevDigest,
		CommittedAt:   committedAt,
		Evidence:      e,
	}
	if err := entry.Seal(); err != nil {
		return nil, err
	}
	dir := s.ledgerDir(e.ComponentID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, fmt.Sprintf("%020d.json", seq))
	if _, err := os.Stat(path); err == nil {
		return nil, fmt.Errorf("ledger entry path already committed: %s", path)
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	b, err := json.MarshalIndent(entry, "", "  ")
	if err != nil {
		return nil, err
	}
	// 记录文件原子 rename 即提交点；此后才发布 latest 指针。
	if err := writeAtomic(path, append(b, '\n')); err != nil {
		return nil, err
	}
	ptr := LatestPointer{
		Format:           LatestIndexFormat,
		ComponentID:      e.ComponentID,
		RecordKind:       KindLedger,
		Seq:              entry.Seq,
		Digest:           entry.RecordDigest,
		EvidenceRevision: e.Revision,
		UpdatedAt:        committedAt,
	}
	if err := s.writePointer(e.ComponentID, ptr); err != nil {
		// 记录已提交但索引发布失败：记录本身在链上，RebuildIndex 可修复指针。
		return entry, fmt.Errorf("ledger record %d committed but latest pointer publish failed: %w", seq, err)
	}
	return entry, nil
}

// Revoke 以 OpRevoke 追加一条撤销记录：复制当前 latest 证据并置撤销标记、
// 递增修订号，原因绑定在账记录上。
func (s *Store) Revoke(component string, expected uint64, reason string) (ComponentEvidence, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sc := s.scanComponent(component)
	if sc.report.FirstBreak != nil {
		return ComponentEvidence{}, &ChainBreakError{Break: *sc.report.FirstBreak}
	}
	old := sc.headEvidence
	if old == nil {
		return ComponentEvidence{}, os.ErrNotExist
	}
	if old.Revision != expected {
		return ComponentEvidence{}, fmt.Errorf("%w: current=%d expected=%d", ErrRevisionConflict, old.Revision, expected)
	}
	next := *old
	next.Revision++
	next.Revoked = true
	next.RevokeReason = reason
	entry, err := s.appendLocked(AppendRequest{
		ExpectedRevision: expected,
		Evidence:         next,
		Operation:        OpRevoke,
		Reason:           reason,
		Source:           "evidence.Store.Revoke",
	})
	if err != nil {
		return ComponentEvidence{}, err
	}
	return entry.Evidence, nil
}

// Latest 返回组件谱系链尾的已提交证据。任一节点损坏或断链时返回
// *ChainBreakError（首个断点），该组件被隔离。
func (s *Store) Latest(component string) (ComponentEvidence, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sc := s.scanComponent(component)
	if sc.report.FirstBreak != nil {
		return ComponentEvidence{}, &ChainBreakError{Break: *sc.report.FirstBreak}
	}
	if sc.headEvidence == nil {
		return ComponentEvidence{}, os.ErrNotExist
	}
	return *sc.headEvidence, nil
}

// LatestAll 按组件名排序后逐个读取；任一组件失败即返回错误（保留基线语义）。
func (s *Store) LatestAll(components []string) (map[string]ComponentEvidence, error) {
	result := make(map[string]ComponentEvidence, len(components))
	ids := append([]string(nil), components...)
	sort.Strings(ids)
	for _, id := range ids {
		e, err := s.Latest(id)
		if err != nil {
			return nil, fmt.Errorf("component %s: %w", id, err)
		}
		result[id] = e
	}
	return result, nil
}

// LatestAllChecked 是故障隔离版批量读取：健康组件进入 healthy；存在首个
// 断点的组件进入 broken（不影响其他组件）；尚无任何修订的组件不出现在
// 两个 map 中，由规划层按 missing_evidence 处理。
func (s *Store) LatestAllChecked(components []string) (map[string]ComponentEvidence, map[string]*Breakpoint, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	healthy := make(map[string]ComponentEvidence, len(components))
	broken := make(map[string]*Breakpoint)
	ids := append([]string(nil), components...)
	sort.Strings(ids)
	for _, id := range ids {
		sc := s.scanComponent(id)
		if sc.report.FirstBreak != nil {
			bp := sc.report.FirstBreak
			broken[id] = bp
			continue
		}
		if sc.headEvidence == nil {
			continue
		}
		healthy[id] = *sc.headEvidence
	}
	return healthy, broken, nil
}

func (s *Store) verifyPayloads(e ComponentEvidence) error {
	check := func(path, digest string) error {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		b, err := io.ReadAll(f)
		if err != nil {
			return err
		}
		actual := DigestBytes(b)
		if actual != digest {
			return fmt.Errorf("%w: %s expected=%s actual=%s", ErrDigestMismatch, path, digest, actual)
		}
		return nil
	}
	if err := check(e.Snapshot.Path, e.Snapshot.Digest); err != nil {
		return err
	}
	for _, seg := range e.Segments {
		if err := check(seg.Path, seg.Digest); err != nil {
			return err
		}
	}
	return nil
}

func safe(id string) string {
	r := strings.NewReplacer("/", "_", "\\", "_", "..", "_")
	return r.Replace(id)
}

func writeAtomic(path string, b []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".evidence-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if err := f.Chmod(0o644); err != nil {
		f.Close()
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(name, path)
}
