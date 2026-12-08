package restore

import (
	"errors"
	"fmt"
	"time"
)

type Status string

const (
	Pending  Status = "PENDING"
	Running  Status = "RUNNING"
	Restored Status = "RESTORED"
	Verified Status = "VERIFIED"
	Failed   Status = "FAILED"
)

// Attempt is one contiguous span in which a process actually executed the run.
//
// StartNanos and EndNanos are host-wide monotonic markers (CLOCK_MONOTONIC on
// Linux), not wall clock: within an Epoch they never decrease, so a conforming
// span can never be negative and a restarted process reads above every interval
// its predecessor committed. Epoch identifies the boot that produced the
// markers; markers from different epochs are not comparable and are never
// subtracted from one another.
//
// StartedAt/EndedAt are wall-clock observations retained only for audit. A
// corrected host clock may move them backwards, so they are never used for
// arithmetic.
//
// EndNanos==0 means the attempt is still open. An attempt abandoned by a dead
// process is closed by the next process at the last marker that process had
// committed (never at a later reading, never by recomputing the interval), and
// is flagged Abandoned so recovery remains visible in the audit trail.
type Attempt struct {
	Seq        int64     `json:"seq"`
	Epoch      string    `json:"epoch,omitempty"`
	StartNanos int64     `json:"start_nanos"`
	EndNanos   int64     `json:"end_nanos,omitempty"`
	StartedAt  time.Time `json:"started_at"`
	EndedAt    time.Time `json:"ended_at,omitempty"`
	Abandoned  bool      `json:"abandoned,omitempty"`
}

func (a Attempt) Open() bool { return a.EndNanos == 0 }

// DurationNanos is the measured RUNNING span of the attempt. An open attempt is
// never counted until it is closed.
func (a Attempt) DurationNanos() int64 {
	if a.Open() {
		return 0
	}
	return a.EndNanos - a.StartNanos
}

type ComponentProgress struct {
	ComponentID string    `json:"component_id"`
	PlanID      string    `json:"plan_id"`
	Digest      string    `json:"digest"`
	Rows        int       `json:"rows"`
	Bytes       int64     `json:"bytes"`
	CommittedAt time.Time `json:"committed_at"`
}

type Run struct {
	ID             string                       `json:"id"`
	PlanID         string                       `json:"plan_id"`
	Root           string                       `json:"root"`
	Status         Status                       `json:"status"`
	StartedAt      time.Time                    `json:"started_at"`
	UpdatedAt      time.Time                    `json:"updated_at"`
	UsableAt       time.Time                    `json:"usable_at,omitempty"`
	ElapsedNanos   int64                        `json:"elapsed_nanos"`
	Progress       map[string]ComponentProgress `json:"progress"`
	Failure        string                       `json:"failure,omitempty"`
	VerificationID string                       `json:"verification_id,omitempty"`

	// Attempts is the ordered ledger of RUNNING intervals. It is append-only;
	// the latest open interval may be closed exactly once.
	Attempts []Attempt `json:"attempts,omitempty"`
	// AttemptCounter is the sequence number of the most recently opened attempt.
	AttemptCounter int64 `json:"attempt_counter,omitempty"`
	// ClockEpoch/ClockFloor are the highest monotonic marker ever committed to
	// disk, in its boot epoch. Within that epoch a restarted process whose clock
	// reads below the floor must not start an attempt.
	ClockEpoch string `json:"clock_epoch,omitempty"`
	ClockFloor int64  `json:"clock_floor,omitempty"`
	// RunNanos is the sum of closed attempt durations. Only actual RUNNING time
	// counts, so deliberate pauses between attempts add nothing.
	RunNanos int64 `json:"run_nanos"`
	// UsableAt and UsableNanos are frozen together once verification passes and
	// are immutable afterwards.
	UsableNanos int64 `json:"usable_nanos"`
}

func (r Run) OpenAttempt() (Attempt, bool) {
	if len(r.Attempts) == 0 {
		return Attempt{}, false
	}
	last := r.Attempts[len(r.Attempts)-1]
	return last, last.Open()
}

// MeasuredNanos is the measured restore time derived from the attempt ledger.
// Runs created before the ledger existed fall back to their stored aggregate.
func (r Run) MeasuredNanos() int64 {
	if len(r.Attempts) == 0 {
		return r.ElapsedNanos
	}
	return r.RunNanos
}

func sumClosed(attempts []Attempt) int64 {
	var sum int64
	for _, a := range attempts {
		sum += a.DurationNanos()
	}
	return sum
}

// closeAbandoned closes an interval left open by a process that died before its
// deferred close ran. The end marker is the highest marker that process had
// already committed, so no time after its last durable action is attributed to
// the attempt and no stored interval is recomputed from a later clock reading.
func (r *Run) closeAbandoned() bool {
	if len(r.Attempts) == 0 {
		return false
	}
	last := &r.Attempts[len(r.Attempts)-1]
	if !last.Open() {
		return false
	}
	if last.Epoch == r.ClockEpoch && r.ClockFloor >= last.StartNanos {
		last.EndNanos = r.ClockFloor
	} else {
		// No committed marker from the same epoch exists, so nothing can be
		// safely attributed. Closing at the start yields a zero span rather
		// than a negative one.
		last.EndNanos = last.StartNanos
	}
	last.EndedAt = r.UpdatedAt
	if last.EndedAt.Before(last.StartedAt) {
		last.EndedAt = last.StartedAt
	}
	last.Abandoned = true
	r.RunNanos = sumClosed(r.Attempts)
	r.ElapsedNanos = r.RunNanos
	return true
}

// Reconcile derives the timing aggregates from the attempt ledger and rejects
// ledgers that a restart or a concurrent writer could have corrupted:
//
//   - negative or non-increasing spans;
//   - overlapping or out-of-order spans, so at most one attempt is RUNNING;
//   - any attempt whose marker ordering would require recomputing an old span.
func (r Run) Reconcile() error {
	if r.AttemptCounter != int64(len(r.Attempts)) {
		return fmt.Errorf("attempt counter %d does not match %d attempts", r.AttemptCounter, len(r.Attempts))
	}
	var sum int64
	for i, a := range r.Attempts {
		if a.Seq <= 0 {
			return fmt.Errorf("attempt %d has invalid sequence %d", i, a.Seq)
		}
		if i > 0 && a.Seq <= r.Attempts[i-1].Seq {
			return fmt.Errorf("attempt sequence %d is not increasing after %d", a.Seq, r.Attempts[i-1].Seq)
		}
		if a.StartNanos < 0 {
			return fmt.Errorf("attempt %d has negative start marker %d", a.Seq, a.StartNanos)
		}
		if i > 0 {
			prev := r.Attempts[i-1]
			if prev.Open() && i-1 != len(r.Attempts)-1 {
				return fmt.Errorf("attempt %d is open but is not the latest attempt", prev.Seq)
			}
			if a.Epoch == prev.Epoch {
				if a.StartNanos < prev.StartNanos {
					return fmt.Errorf("attempt %d starts before attempt %d despite a non-decreasing clock", a.Seq, prev.Seq)
				}
				if !prev.Open() && a.StartNanos < prev.EndNanos {
					return fmt.Errorf("attempt %d overlaps attempt %d", a.Seq, prev.Seq)
				}
			}
		}
		if a.Open() {
			if i != len(r.Attempts)-1 {
				return fmt.Errorf("attempt %d is open but is not the latest attempt", a.Seq)
			}
			continue
		}
		if a.EndNanos < a.StartNanos {
			return fmt.Errorf("attempt %d ends %d before it starts %d", a.Seq, a.EndNanos, a.StartNanos)
		}
		sum += a.DurationNanos()
	}
	if r.RunNanos != sum {
		return fmt.Errorf("run total %d does not match measured attempt total %d", r.RunNanos, sum)
	}
	if r.ClockFloor < 0 {
		return fmt.Errorf("clock floor %d is negative", r.ClockFloor)
	}
	return nil
}

var ErrClockRegression = errors.New("clock marker is below the committed floor; a restarted monotonic clock cannot be trusted")

var ErrAttemptInFlight = errors.New("another attempt is already running this restore")

var ErrUsableFrozen = errors.New("usable instant is already frozen")
