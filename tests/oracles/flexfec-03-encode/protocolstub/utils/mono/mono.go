// Minimal stand-in for github.com/livekit/protocol/utils/mono, sealed by SOURCE.json.
//
// pkg/sfu/flexfec/encoder.go reads the clock only through mono.UnixNano(), at four sites:
// NewEncoder (seeding the adaptive window), Encode, OnReceiverReport and RecordSent. The real
// function returns monotonic nanoseconds, and the sealed code only ever differences it or
// divides it by 1e6, so this stub returns nanoseconds from a virtual clock that only the
// producer advances. No other behaviour of the package is reachable without a clock.
package mono

import "sync/atomic"

var nanos atomic.Int64

// Set places the virtual clock. Called once per produced row, before the row runs.
func Set(v int64) { nanos.Store(v) }

// Advance moves the virtual clock by d nanoseconds and returns the new value.
func Advance(d int64) int64 { return nanos.Add(d) }

// UnixNano is the only sealed entry point: encoder.go:108, :141, :306, :402.
func UnixNano() int64 { return nanos.Load() }
