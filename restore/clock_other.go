//go:build !linux

package restore

import "time"

// On hosts without CLOCK_MONOTONIC the marker falls back to a single process
// start instant. The floor guard still rejects a restarted clock that reads
// lower than any committed interval; only cross-restart waiting time is
// under-counted, and deliberate pauses are outside RUNNING time either way.
var epochStart = time.Now()

func monotonicNow() time.Duration { return time.Since(epochStart) }

// monotonicEpoch is empty where no boot identity is exposed. Every marker then
// shares one epoch and the floor guard alone protects the ledger.
func monotonicEpoch() string { return "" }
