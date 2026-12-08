package restore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
)

// lockRun takes the per-run execution lock for the duration of one attempt.
//
// The lock file is created with O_CREATE|O_EXCL, which the kernel makes atomic
// for processes that share a filesystem, so two concurrent resumes cannot both
// win: exactly one becomes the active attempt and the other receives
// ErrAttemptInFlight. A process that dies mid-attempt leaves the file behind,
// so the file records the owner PID and the host process start marker; a later
// resume on the same host may reclaim it only when that PID is provably gone
// (a recycled PID is detected by the differing start marker).
func (j *Journal) lockRun(runID string) (func(), error) {
	dir := filepath.Dir(j.path(runID))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "attempt.lock")
	for tries := 0; tries < 3; tries++ {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if err == nil {
			owner := lockOwner{PID: os.Getpid(), Start: processStartKey(os.Getpid())}
			_, werr := fmt.Fprintln(f, strconv.Itoa(owner.PID)+" "+owner.Start)
			cerr := f.Close()
			if werr != nil || cerr != nil {
				os.Remove(path)
				return nil, errors.Join(werr, cerr)
			}
			return func() { releaseLock(path, owner) }, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return nil, err
		}
		owner, ok := readLockOwner(path)
		if ok && processAlive(owner) {
			return nil, ErrAttemptInFlight
		}
		// The owner is provably dead or the lock is unparsable and therefore
		// cannot be attributed to a live attempt. Re-verify the exact bytes at
		// removal time so a lock reclaimed by another process is not deleted.
		before, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		cur, ok := parseLockOwner(string(before))
		if ok && processAlive(cur) {
			return nil, ErrAttemptInFlight
		}
		_ = os.Remove(path)
	}
	return nil, ErrAttemptInFlight
}

type lockOwner struct {
	PID   int
	Start string
}

func processStartKey(pid int) string {
	b, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	if err != nil {
		return ""
	}
	// The 22nd field is starttime. The comm field may contain spaces, so scan
	// from the closing parenthesis of field 2 before counting separators.
	end := -1
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] == ')' {
			end = i
			break
		}
	}
	if end < 0 {
		return ""
	}
	fields := 0
	for i := end + 1; i < len(b); i++ {
		if b[i] == ' ' {
			fields++
			if fields == 20 {
				start := i + 1
				for j := start; j < len(b); j++ {
					if b[j] == ' ' || b[j] == '\n' {
						return string(b[start:j])
					}
				}
				return string(b[start:])
			}
		}
	}
	return ""
}

func readLockOwner(path string) (lockOwner, bool) {
	b, err := os.ReadFile(path)
	if err != nil {
		return lockOwner{}, false
	}
	return parseLockOwner(string(b))
}

func parseLockOwner(s string) (lockOwner, bool) {
	sep := -1
	for i := 0; i < len(s); i++ {
		if s[i] == ' ' || s[i] == '\n' || s[i] == '\r' {
			sep = i
			break
		}
	}
	if sep < 0 {
		return lockOwner{}, false
	}
	pid, err := strconv.Atoi(s[:sep])
	if err != nil || pid <= 0 {
		return lockOwner{}, false
	}
	start := s[sep+1:]
	for len(start) > 0 && (start[len(start)-1] == '\n' || start[len(start)-1] == '\r') {
		start = start[:len(start)-1]
	}
	return lockOwner{PID: pid, Start: start}, true
}

func processAlive(owner lockOwner) bool {
	proc, err := os.FindProcess(owner.PID)
	if err != nil {
		return false
	}
	if err := proc.Signal(syscall.Signal(0)); err != nil {
		// EPERM means the PID exists but belongs to another user; treat it as
		// alive rather than risk stealing an active attempt.
		if errors.Is(err, os.ErrPermission) {
			return true
		}
		return false
	}
	if owner.Start == "" {
		return true
	}
	live := processStartKey(owner.PID)
	// An unreadable start marker (non-/proc hosts) falls back to the PID probe.
	return live == "" || live == owner.Start
}

func releaseLock(path string, owner lockOwner) {
	if cur, ok := readLockOwner(path); ok && cur == owner {
		_ = os.Remove(path)
	}
}
