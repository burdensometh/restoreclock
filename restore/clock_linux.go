//go:build linux

package restore

import (
	"os"
	"strings"
	"syscall"
	"time"
	"unsafe"
)

// CLOCK_MONOTONIC is 1 on every Linux architecture the package supports. It
// advances across processes and survives a new process starting, which is what
// makes attempt intervals comparable after a restart on the same host.
const clockMonotonic = 1

func monotonicNow() time.Duration {
	var ts syscall.Timespec
	if _, _, errno := syscall.Syscall(syscall.SYS_CLOCK_GETTIME, clockMonotonic, uintptr(unsafe.Pointer(&ts)), 0); errno != 0 {
		return time.Since(bootFallback)
	}
	return time.Duration(ts.Nano())
}

// monotonicEpoch identifies the boot that the CLOCK_MONOTONIC reading belongs
// to. CLOCK_MONOTONIC restarts at boot, so markers from two different boots are
// not comparable; the boot id makes that explicit instead of silently
// subtracting incomparable numbers.
func monotonicEpoch() string {
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

// bootFallback is only consulted if the kernel refuses CLOCK_MONOTONIC, which
// does not happen on Linux. It keeps the marker non-decreasing within a process.
var bootFallback = time.Now()
