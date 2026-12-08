package planner

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"restoreclock/evidence"
)

// ErrCursorStale is returned when a cursor bound to one evidence revision set
// is checked against a different revision set. A stale cursor must never be
// advanced: its positions describe the old intervals. Callers construct a new
// cursor (or rebind) after an evidence revision change.
var ErrCursorStale = errors.New("cut cursor bound to a previous evidence revision")

// intervalCursor is the bounded-memory position of one component inside its
// contiguous coverage intervals.
//
// A validated component exposes the descending boundary sequence
//
//	b[0] = Snapshot.At
//	b[k] = Segments[k-1].Through   (segments in first-sequence order)
//
// The cursor stores only an index into the evidence's existing segment slice.
// It never copies the segments, never builds a boundary slice and never
// allocates while advancing. When segments were stored out of sequence order
// (the evidence validator sorts a copy defensively), a small index permutation
// is built once; the sweep state itself remains O(1) per component.
type intervalCursor struct {
	component string
	snapAt    time.Time
	segs      []evidence.Segment

	// order[k] is the stored index of the k-th segment in canonical
	// first-sequence order. Nil when the stored slice is already the chain.
	order []int

	// pos is the index of the current boundary in the virtual sequence
	// b[0..len(segs)]. -1 means every boundary has been consumed.
	pos int
}

func newIntervalCursor(id string, e evidence.ComponentEvidence) *intervalCursor {
	c := &intervalCursor{component: id, snapAt: e.Snapshot.At, segs: e.Segments, pos: len(e.Segments)}
	if !segmentsAlreadyInChainOrder(e) {
		c.order = make([]int, len(e.Segments))
		for i := range c.order {
			c.order[i] = i
		}
		sort.Slice(c.order, func(i, j int) bool {
			return e.Segments[c.order[i]].FirstSeq < e.Segments[c.order[j]].FirstSeq
		})
	}
	return c
}

// segmentsAlreadyInChainOrder reports whether the stored segment slice walks
// the same contiguous first-sequence chain that evidence.Validate accepts.
// Validate has already passed for the evidence handed to the cursor, so a
// successful stored-order chain means the stored order is the canonical one.
func segmentsAlreadyInChainOrder(e evidence.ComponentEvidence) bool {
	want := e.Snapshot.LastSeq + 1
	lastTime := e.Snapshot.At
	for _, s := range e.Segments {
		if s.FirstSeq != want {
			return false
		}
		if s.From.Before(lastTime) || s.Through.Before(s.From) {
			return false
		}
		want = s.LastSeq + 1
		lastTime = s.Through
	}
	return true
}

// boundaryAt returns boundary b, where b == 0 is the snapshot boundary and
// b >= 1 is the Through time of the b-th canonical segment.
func (c *intervalCursor) boundaryAt(b int) time.Time {
	if b == 0 {
		return c.snapAt
	}
	if c.order != nil {
		return c.segs[c.order[b-1]].Through
	}
	return c.segs[b-1].Through
}

// current returns the boundary the cursor is positioned at.
func (c *intervalCursor) current() (time.Time, bool) {
	if c.pos < 0 {
		return time.Time{}, false
	}
	return c.boundaryAt(c.pos), true
}

// consumeEqual moves past the current boundary and every consecutive boundary
// with the same instant (duplicate segment ends or zero-length intervals).
func (c *intervalCursor) consumeEqual(t time.Time) {
	for c.pos >= 0 && c.boundaryAt(c.pos).Equal(t) {
		c.pos--
	}
}

// CutCandidate is one distinct instant in the descending union of all
// component coverage boundaries.
type CutCandidate struct {
	// Time is the candidate instant normalized to UTC, matching the values
	// the map-based planner used as candidate keys.
	Time time.Time

	// Ordinal is the 0-based position in descending candidate order.
	Ordinal int

	// Shared reports whether every ordered component covers Time exactly.
	Shared bool

	// Missing is the first component in restore order that does not cover
	// Time when Shared is false.
	Missing string
}

// CutCursor is a memory-bounded interval cursor over the common-cut search.
//
// It performs a k-way descending merge of the per-component boundary sequences:
// each step takes the largest current boundary across components as the next
// candidate and advances every component sitting on that instant. The cursor
// state is O(components) and a full sweep allocates no candidate pool, no
// coverage maps and no per-candidate slices.
//
// A CutCursor may be driven incrementally. It is bound to the evidence
// identities captured at construction; after an evidence revision change the
// caller must CheckBinding (or simply build a fresh cursor, as Builder.Build
// does on every plan request) and must not keep advancing the old positions.
type CutCursor struct {
	order []string
	parts []*intervalCursor

	// binding maps component id to the exact evidence identity the cursor
	// was built from. Empty when constructed through the internal path that
	// reuses identities already computed by the Builder.
	binding  map[string]string
	revision map[string]uint64

	ordinal   int
	exhausted bool
}

// NewCutCursor builds a cursor for order over all and binds it to the exact
// evidence revisions and canonical identities. It is the reusable entry
// point for callers that want to drive the sweep themselves.
func NewCutCursor(order []string, all map[string]evidence.ComponentEvidence) (*CutCursor, error) {
	c := newCutCursor(order, all)
	c.binding = make(map[string]string, len(order))
	c.revision = make(map[string]uint64, len(order))
	for _, id := range order {
		e, ok := all[id]
		if !ok {
			return nil, fmt.Errorf("cut cursor: missing evidence for component %s", id)
		}
		idn, err := e.Identity()
		if err != nil {
			return nil, fmt.Errorf("cut cursor identity %s: %w", id, err)
		}
		c.binding[id] = idn
		c.revision[id] = e.Revision
	}
	return c, nil
}

// newCutCursor builds an unbound cursor. Builder.Build validates the evidence
// and computes identities itself, so it reuses this constructor to avoid a
// second serialization pass.
func newCutCursor(order []string, all map[string]evidence.ComponentEvidence) *CutCursor {
	c := &CutCursor{order: append([]string(nil), order...)}
	c.parts = make([]*intervalCursor, 0, len(order))
	for _, id := range c.order {
		c.parts = append(c.parts, newIntervalCursor(id, all[id]))
	}
	return c
}

// CheckBinding verifies that all still contains the exact revisions and
// evidence identities the cursor was constructed from. It returns
// ErrCursorStale (wrapped) after any revision or content change, including
// removal of a component.
func (c *CutCursor) CheckBinding(all map[string]evidence.ComponentEvidence) error {
	if c.binding == nil {
		// Internal cursor without a captured binding: nothing reusable to
		// validate; callers that need invalidation guarantees use NewCutCursor.
		return nil
	}
	for _, id := range c.order {
		e, ok := all[id]
		if !ok {
			return fmt.Errorf("%w: component %s evidence was removed", ErrCursorStale, id)
		}
		if e.Revision != c.revision[id] {
			return fmt.Errorf("%w: component %s revision changed %d -> %d", ErrCursorStale, id, c.revision[id], e.Revision)
		}
		idn, err := e.Identity()
		if err != nil {
			return fmt.Errorf("cut cursor identity %s: %w", id, err)
		}
		if idn != c.binding[id] {
			return fmt.Errorf("%w: component %s evidence identity changed at revision %d", ErrCursorStale, id, e.Revision)
		}
	}
	return nil
}

// Next returns the next distinct candidate in descending boundary order.
// The boolean is false once every component boundary has been consumed.
func (c *CutCursor) Next() (CutCandidate, bool) {
	if c.exhausted {
		return CutCandidate{}, false
	}
	var max time.Time
	have := false
	for _, p := range c.parts {
		if cur, ok := p.current(); ok && (!have || cur.After(max)) {
			max = cur
			have = true
		}
	}
	if !have {
		c.exhausted = true
		return CutCandidate{}, false
	}
	cand := CutCandidate{Time: max.UTC(), Ordinal: c.ordinal}
	c.ordinal++
	for i, p := range c.parts {
		cur, ok := p.current()
		if ok && cur.Equal(max) {
			// This component covers the candidate; consume all boundaries at
			// this instant so the merge advances to the next lower one.
			p.consumeEqual(max)
			continue
		}
		if cand.Missing == "" {
			cand.Missing = c.order[i]
		}
	}
	cand.Shared = cand.Missing == ""
	return cand, true
}

// Reset restarts the sweep from the newest boundary without rebuilding the
// per-component position objects. It is only safe to call after the cursor has
// been (re)bound to the same evidence; for a revision change callers must use
// NewCutCursor with the new evidence instead of reusing old positions.
func (c *CutCursor) Reset() {
	for _, p := range c.parts {
		p.pos = len(p.segs)
	}
	c.ordinal = 0
	c.exhausted = false
}
