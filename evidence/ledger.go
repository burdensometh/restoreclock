package evidence

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Ledger 是追加式证据修订账。每条账记录（Entry）都携带前驱摘要、操作、
// 原因与批次来源，并对自身规范内容做摘要密封；记录之间通过 prev_digest
// 形成可验证谱系。latest 指针（latest.json）是可重建的派生索引，只能指向
// 扫描中验证通过的已提交记录。
//
// 磁盘布局（root 即 evidence store 根）：
//
//	<root>/<safe(component)>/00000000000000000001.json   旧版裸证据（原位只读兼容）
//	<root>/<safe(component)>/00000000000000000002.json   旧版裸证据（撤销/替换副本）
//	<root>/<safe(component)>/latest.json               派生 latest 指针（可重建）
//	<root>/<safe(component)>/ledger/00000000000000000001.json  新版账记录信封
//	<root>/<safe(component)>/ledger/00000000000000000002.json
//
// 旧目录中的编号文件永远不被改写或移动；新账的第一条记录以最后一个旧文件
// 的内容摘要作为前驱锚点，从而把历史修订接入同一条谱系。

const (
	LedgerEntryFormat = 1
	LatestIndexFormat = 1

	ledgerDirName  = "ledger"
	latestFileName = "latest.json"

	KindLegacy = "legacy-file"
	KindLedger = "ledger-entry"

	// GenesisPrevDigest 是没有旧版前缀时第一条账记录的固定前驱锚点。
	GenesisPrevDigest = "sha256:" + "restoreclock/evidence/ledger/genesis/v1"
)

// Operation 标识一条修订记录的业务操作。
type Operation string

const (
	// OpReplace 发布一份新的证据修订，取代当前 latest（采集/替换批次）。
	OpReplace Operation = "replace"
	// OpRevoke 撤销当前证据修订；嵌入的证据带 Revoked 标记与原因。
	OpRevoke Operation = "revoke"
)

// AppendRequest 是追加一条账记录的输入。ExpectedRevision 是调用方看到的
// 当前证据修订号（0 表示组件尚无任何修订），Evidence.Revision 必须等于
// 当前修订号 + 1，沿用基线的乐观并发规则。
type AppendRequest struct {
	ExpectedRevision uint64
	Evidence         ComponentEvidence
	Operation        Operation
	Reason           string
	BatchID          string
	Source           string
	Actor            string
	RequestDigest    string
	CommittedAt      time.Time
}

// Entry 是追加式修订账中的一条不可变记录信封。
type Entry struct {
	Format        int               `json:"format"`
	Seq           uint64            `json:"seq"`
	ComponentID   string            `json:"component_id"`
	Operation     Operation         `json:"operation"`
	Reason        string            `json:"reason,omitempty"`
	BatchID       string            `json:"batch_id,omitempty"`
	Source        string            `json:"source,omitempty"`
	Actor         string            `json:"actor,omitempty"`
	RequestDigest string            `json:"request_digest,omitempty"`
	PrevDigest    string            `json:"prev_digest"`
	RecordDigest  string            `json:"record_digest"`
	CommittedAt   time.Time         `json:"committed_at"`
	Evidence      ComponentEvidence `json:"evidence"`
}

// canonicalBytes 返回用于摘要密封的规范编码：RecordDigest 字段置空后按
// 结构体字段顺序 JSON 序列化，因此与缩进、换行和文件格式无关。
func (e Entry) canonicalBytes() ([]byte, error) {
	c := e
	c.RecordDigest = ""
	return json.Marshal(c)
}

// Seal 计算并写入自身记录摘要。
func (e *Entry) Seal() error {
	b, err := e.canonicalBytes()
	if err != nil {
		return err
	}
	e.RecordDigest = DigestBytes(b)
	return nil
}

// DigestVerified 报告存储的 RecordDigest 是否与重算结果一致。
func (e Entry) DigestVerified() bool {
	b, err := e.canonicalBytes()
	if err != nil {
		return false
	}
	return DigestBytes(b) == e.RecordDigest && e.RecordDigest != ""
}

// LatestPointer 是 <component>/latest.json 派生索引。它只命名一条已经过
// 全链验证的已提交记录；索引损坏或丢失可由 RebuildIndex 无损重建。
type LatestPointer struct {
	Format           int       `json:"format"`
	ComponentID      string    `json:"component_id"`
	RecordKind       string    `json:"record_kind"`
	Seq              uint64    `json:"seq"`
	Digest           string    `json:"digest"`
	EvidenceRevision uint64    `json:"evidence_revision"`
	UpdatedAt        time.Time `json:"updated_at"`
}

// Breakpoint 描述一个组件谱系中的首个断点。损坏或断链只影响该组件，
// 扫描在首个断点处停止该组件的链验证，其他组件照常读取。
type Breakpoint struct {
	ComponentID string `json:"component_id"`
	Position    int    `json:"position"`
	Kind        string `json:"kind"`
	Seq         uint64 `json:"seq"`
	Path        string `json:"path"`
	Code        string `json:"code"`
	Detail      string `json:"detail"`
	Expected    string `json:"expected,omitempty"`
	Actual      string `json:"actual,omitempty"`
}

func (b Breakpoint) Error() string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "evidence chain break for component %s at position %d (%s", b.ComponentID, b.Position, b.Kind)
	if b.Seq != 0 {
		fmt.Fprintf(&sb, " seq=%d", b.Seq)
	}
	fmt.Fprintf(&sb, "): %s", b.Code)
	if b.Path != "" {
		fmt.Fprintf(&sb, " %s", b.Path)
	}
	if b.Detail != "" {
		fmt.Fprintf(&sb, ": %s", b.Detail)
	}
	if b.Expected != "" || b.Actual != "" {
		fmt.Fprintf(&sb, " [expected=%s actual=%s]", b.Expected, b.Actual)
	}
	return sb.String()
}

// ErrChainBreak 是断链/损坏的哨兵错误，可用 errors.Is 判定。
var ErrChainBreak = errors.New("evidence revision chain break")

// ChainBreakError 携带首个断点的结构化信息。
type ChainBreakError struct {
	Break Breakpoint
}

func (e *ChainBreakError) Error() string { return e.Break.Error() }
func (e *ChainBreakError) Unwrap() error { return ErrChainBreak }

// NodeInfo 是谱系中一个节点的只读视图。
type NodeInfo struct {
	Kind      string `json:"kind"`
	Seq       uint64 `json:"seq"`
	Path      string `json:"path"`
	Digest    string `json:"digest"`
	Revision  uint64 `json:"evidence_revision"`
	Operation string `json:"operation,omitempty"`
	Reason    string `json:"reason,omitempty"`
	BatchID   string `json:"batch_id,omitempty"`
	Valid     bool   `json:"valid"`
}

// ComponentReport 是单个组件的谱系检查结果。
type ComponentReport struct {
	ComponentID  string         `json:"component_id"`
	Directory    string         `json:"directory"`
	Exists       bool           `json:"exists"`
	Healthy      bool           `json:"healthy"`
	Nodes        []NodeInfo     `json:"nodes"`
	Head         *NodeInfo      `json:"head,omitempty"`
	Pointer      *LatestPointer `json:"pointer,omitempty"`
	PointerOK    bool           `json:"pointer_ok,omitempty"`
	PointerIssue string         `json:"pointer_issue,omitempty"`
	FirstBreak   *Breakpoint    `json:"first_break,omitempty"`
}

// Report 是多组件谱系检查/重建结果。
type Report struct {
	Root        string            `json:"root"`
	GeneratedAt time.Time         `json:"generated_at"`
	Components  []ComponentReport `json:"components"`
}

// HasBreaks 报告是否有任意组件存在首个断点。
func (r *Report) HasBreaks() bool {
	if r == nil {
		return false
	}
	for i := range r.Components {
		if r.Components[i].FirstBreak != nil {
			return true
		}
	}
	return false
}

// Break 返回指定组件的首个断点（若有）。
func (r *Report) Break(component string) *Breakpoint {
	if r == nil {
		return nil
	}
	for i := range r.Components {
		if r.Components[i].ComponentID == component {
			return r.Components[i].FirstBreak
		}
	}
	return nil
}

type scannedComponent struct {
	report       ComponentReport
	headEvidence *ComponentEvidence
}

func (s *Store) componentDir(id string) string {
	return filepath.Join(s.root, safe(id))
}

func (s *Store) ledgerDir(id string) string {
	return filepath.Join(s.componentDir(id), ledgerDirName)
}

// numericJSONFiles 返回目录下文件名主干为纯数字的 .json 文件的有序路径。
func numericJSONFiles(dir string) []string {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var out []string
	for _, en := range entries {
		if en.IsDir() {
			continue
		}
		name := en.Name()
		if !strings.HasSuffix(name, ".json") {
			continue
		}
		stem := strings.TrimSuffix(name, ".json")
		if _, err := strconv.ParseUint(stem, 10, 64); err != nil {
			continue
		}
		out = append(out, filepath.Join(dir, name))
	}
	sort.Strings(out)
	return out
}

func numericSeq(path string) uint64 {
	stem := strings.TrimSuffix(filepath.Base(path), ".json")
	n, _ := strconv.ParseUint(stem, 10, 64)
	return n
}

// scanComponent 重扫一个组件的完整统一谱系（旧版编号文件前缀 + 新版账
// 记录），逐项做解析、结构校验、自摘要与前驱链接验证，并记录首个断点。
// 该函数不持有锁，调用方负责加锁。
func (s *Store) scanComponent(id string) scannedComponent {
	dir := s.componentDir(id)
	cr := ComponentReport{ComponentID: id, Directory: dir, Nodes: []NodeInfo{}}
	if st, err := os.Stat(dir); err == nil && st.IsDir() {
		cr.Exists = true
	}

	type node struct {
		info   NodeInfo
		legacy *ComponentEvidence
		entry  *Entry
		digest string
	}
	var nodes []node
	position := 0
	var firstBreak *Breakpoint
	setBreak := func(code, kind string, seq uint64, path, detail, expected, actual string) {
		if firstBreak != nil {
			return
		}
		bp := &Breakpoint{ComponentID: id, Position: position, Kind: kind, Seq: seq,
			Path: path, Code: code, Detail: detail, Expected: expected, Actual: actual}
		firstBreak = bp
		cr.FirstBreak = bp
	}

	// 1) 旧版编号裸证据文件：原位读取，按文件名序号排序，作为谱系前缀。
	for _, p := range numericJSONFiles(dir) {
		position++
		seq := numericSeq(p)
		raw, err := os.ReadFile(p)
		if err != nil {
			setBreak("read_error", KindLegacy, seq, p, err.Error(), "", "")
			cr.Nodes = append(cr.Nodes, NodeInfo{Kind: KindLegacy, Seq: seq, Path: p, Valid: false})
			continue
		}
		var ev ComponentEvidence
		if err := json.Unmarshal(raw, &ev); err != nil {
			setBreak("corrupt_json", KindLegacy, seq, p, "decode legacy evidence: "+err.Error(), "", "")
			cr.Nodes = append(cr.Nodes, NodeInfo{Kind: KindLegacy, Seq: seq, Path: p, Digest: DigestBytes(raw), Valid: false})
			continue
		}
		if ev.ComponentID != "" && ev.ComponentID != id {
			setBreak("component_mismatch", KindLegacy, seq, p,
				fmt.Sprintf("file belongs to component %q", ev.ComponentID), id, ev.ComponentID)
		}
		if err := ev.Validate(); err != nil {
			setBreak("invalid_evidence", KindLegacy, seq, p, err.Error(), "", "")
		}
		digest := DigestBytes(raw)
		info := NodeInfo{Kind: KindLegacy, Seq: seq, Path: p, Digest: digest, Revision: ev.Revision, Valid: firstBreak == nil}
		cr.Nodes = append(cr.Nodes, info)
		nodes = append(nodes, node{info: info, legacy: &ev, digest: digest})
	}

	// 2) 新版账记录信封：按 seq 排序并验证密封与链接。
	ledgerIndex := 0
	for _, p := range numericJSONFiles(filepath.Join(dir, ledgerDirName)) {
		position++
		nameSeq := numericSeq(p)
		ledgerIndex++
		raw, err := os.ReadFile(p)
		if err != nil {
			setBreak("read_error", KindLedger, nameSeq, p, err.Error(), "", "")
			cr.Nodes = append(cr.Nodes, NodeInfo{Kind: KindLedger, Seq: nameSeq, Path: p, Valid: false})
			continue
		}
		var en Entry
		if err := json.Unmarshal(raw, &en); err != nil {
			setBreak("corrupt_json", KindLedger, nameSeq, p, "decode ledger entry: "+err.Error(), "", "")
			cr.Nodes = append(cr.Nodes, NodeInfo{Kind: KindLedger, Seq: nameSeq, Path: p, Valid: false})
			continue
		}
		if en.Format != LedgerEntryFormat {
			setBreak("unknown_format", KindLedger, nameSeq, p,
				fmt.Sprintf("unsupported ledger entry format %d", en.Format), strconv.Itoa(LedgerEntryFormat), strconv.Itoa(en.Format))
		}
		if en.ComponentID != "" && en.ComponentID != id {
			setBreak("component_mismatch", KindLedger, en.Seq, p,
				fmt.Sprintf("entry belongs to component %q", en.ComponentID), id, en.ComponentID)
		}
		if en.Seq != nameSeq {
			setBreak("seq_filename_mismatch", KindLedger, nameSeq, p,
				"entry seq does not match file number", strconv.FormatUint(nameSeq, 10), strconv.FormatUint(en.Seq, 10))
		}
		if en.Seq != uint64(ledgerIndex) {
			setBreak("seq_gap", KindLedger, en.Seq, p,
				fmt.Sprintf("ledger sequence gap: expected seq %d", ledgerIndex),
				strconv.FormatUint(uint64(ledgerIndex), 10), strconv.FormatUint(en.Seq, 10))
		}
		if err := en.Evidence.Validate(); err != nil {
			setBreak("invalid_evidence", KindLedger, en.Seq, p, err.Error(), "", "")
		}
		if !en.DigestVerified() {
			want := en.RecordDigest
			got := DigestBytes(mustCanonical(en))
			setBreak("record_digest_mismatch", KindLedger, en.Seq, p,
				"entry record digest does not match canonical content", want, got)
		}
		// 前驱链接：统一谱系中紧邻的上一个节点（旧文件或上一条账记录）。
		var expectedPrev string
		if len(nodes) > 0 {
			expectedPrev = nodes[len(nodes)-1].digest
		} else {
			expectedPrev = GenesisPrevDigest
		}
		if en.PrevDigest != expectedPrev {
			setBreak("prev_link_mismatch", KindLedger, en.Seq, p,
				"predecessor digest does not bind to the previous committed record",
				expectedPrev, en.PrevDigest)
		}
		valid := firstBreak == nil
		info := NodeInfo{Kind: KindLedger, Seq: en.Seq, Path: p, Digest: en.RecordDigest,
			Revision: en.Evidence.Revision, Operation: string(en.Operation), Reason: en.Reason,
			BatchID: en.BatchID, Valid: valid}
		cr.Nodes = append(cr.Nodes, info)
		nodes = append(nodes, node{info: info, entry: &en, digest: en.RecordDigest})
	}

	// 3) 派生 latest 指针校验（指针问题可由重建修复，不计为链断点）。
	if pb, err := os.ReadFile(filepath.Join(dir, latestFileName)); err == nil {
		var ptr LatestPointer
		if err := json.Unmarshal(pb, &ptr); err != nil {
			cr.PointerIssue = "latest pointer is corrupt: " + err.Error()
		} else {
			cr.Pointer = &ptr
			matched := false
			for i := range cr.Nodes {
				n := cr.Nodes[i]
				if n.Kind == ptr.RecordKind && n.Seq == ptr.Seq && n.Digest == ptr.Digest {
					matched = true
					break
				}
			}
			if ptr.ComponentID != id {
				cr.PointerIssue = fmt.Sprintf("pointer belongs to component %q", ptr.ComponentID)
			} else if !matched {
				cr.PointerIssue = "latest pointer does not name any committed record in the chain"
			} else {
				cr.PointerOK = true
			}
		}
	} else if !os.IsNotExist(err) {
		cr.PointerIssue = "cannot read latest pointer: " + err.Error()
	}

	// 链本身（记录解析、密封、链接、证据结构）无断点且至少有一个节点即健康；
	// 指针问题属于可重建索引问题，不影响链健康判定。
	cr.Healthy = cr.FirstBreak == nil && len(nodes) > 0

	if len(nodes) > 0 {
		head := nodes[len(nodes)-1]
		hi := head.info
		cr.Head = &hi
		if head.legacy != nil {
			sc := scannedComponent{report: cr, headEvidence: head.legacy}
			return sc
		}
		sc := scannedComponent{report: cr, headEvidence: &head.entry.Evidence}
		return sc
	}
	return scannedComponent{report: cr}
}

// mustCanonical 仅用于断点诊断中的重算摘要；失败时返回 nil。
func mustCanonical(e Entry) []byte {
	b, err := e.canonicalBytes()
	if err != nil {
		return nil
	}
	return b
}

// Inspect 重扫给定组件（ids 为空时枚举 root 下全部组件目录），返回每个
// 组件的谱系报告。链损坏只体现在对应组件的 FirstBreak 中。
func (s *Store) Inspect(ids []string) (*Report, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.inspectLocked(ids)
}

func (s *Store) inspectLocked(ids []string) (*Report, error) {
	componentIDs := append([]string(nil), ids...)
	if len(componentIDs) == 0 {
		entries, err := os.ReadDir(s.root)
		if err != nil && !os.IsNotExist(err) {
			return nil, err
		}
		for _, en := range entries {
			if en.IsDir() {
				componentIDs = append(componentIDs, en.Name())
			}
		}
	}
	sort.Strings(componentIDs)
	rep := &Report{Root: s.root, GeneratedAt: time.Now().UTC(), Components: []ComponentReport{}}
	for _, id := range componentIDs {
		sc := s.scanComponent(id)
		rep.Components = append(rep.Components, sc.report)
	}
	return rep, nil
}

// RebuildIndex 重扫组件谱系并把 latest 指针重写到链尾的已提交记录。
// 它只重建派生索引，绝不新增、改写或删除任何账记录/旧目录文件，因此
// 证据内容与计划身份保持不变。存在链断点的组件被隔离：不重写指针，
// 其首个断点进入报告；其他组件正常重建。ids 为空表示全部组件。
func (s *Store) RebuildIndex(ids ...string) (*Report, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rep, err := s.inspectLocked(ids)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	for i := range rep.Components {
		cr := &rep.Components[i]
		if cr.FirstBreak != nil || cr.Head == nil {
			continue
		}
		ptr := LatestPointer{Format: LatestIndexFormat, ComponentID: cr.ComponentID,
			RecordKind: cr.Head.Kind, Seq: cr.Head.Seq, Digest: cr.Head.Digest,
			EvidenceRevision: cr.Head.Revision, UpdatedAt: now}
		if err := s.writePointer(cr.ComponentID, ptr); err != nil {
			return rep, err
		}
		cr.Pointer = &ptr
		cr.PointerOK = true
		cr.PointerIssue = ""
	}
	return rep, nil
}

func (s *Store) writePointer(id string, ptr LatestPointer) error {
	b, err := json.MarshalIndent(ptr, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomic(filepath.Join(s.componentDir(id), latestFileName), append(b, '\n'))
}

// Ledger 返回一个组件的全部新版账记录（按 seq 排序），并在链损坏时
// 返回 *ChainBreakError（首个断点）。旧版编号文件不在此返回，用 Inspect
// 可查看统一谱系节点。
func (s *Store) Ledger(component string) ([]Entry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sc := s.scanComponent(component)
	if sc.report.FirstBreak != nil {
		return nil, &ChainBreakError{Break: *sc.report.FirstBreak}
	}
	paths := numericJSONFiles(s.ledgerDir(component))
	out := make([]Entry, 0, len(paths))
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		var en Entry
		if err := json.Unmarshal(raw, &en); err != nil {
			return nil, err
		}
		out = append(out, en)
	}
	return out, nil
}
