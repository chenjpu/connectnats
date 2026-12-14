// Copyright 2026 chenjpu
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package connectnats

import (
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
)

// TestingT is the part of *testing.T and *testing.B that StreamTracker's
// assertions use. Keeping it an interface means this package does not import
// testing, so a caller can also pass a benchmark or a custom harness.
type TestingT interface {
	Helper()
	Fatalf(format string, args ...any)
}

// StreamTracker counts the streams reported by Metrics.StreamStarted and
// Metrics.StreamEnded.
//
// The library bounds a caller's leak but cannot prevent one: a stream that is
// never closed keeps a concurrency slot and a route until the transport or the
// service shuts down. Metrics already reports the pair that exposes it, and
// StreamTracker compares the two so a forgotten Close fails the test that
// caused it. It lives in this package, rather than in a separate test module,
// so the assertion always ships with the API version it checks.
//
// The zero value is not usable; obtain one from NewStreamTracker.
type StreamTracker struct {
	started atomic.Int64
	ended   atomic.Int64
	// live is maintained by the callbacks rather than computed from started
	// and ended, so a reader sees one instant instead of two loads that a
	// concurrent start or end can straddle. Without it an assertion can read
	// started before a new stream and ended after it, and conclude that no
	// stream is live while one is.
	live atomic.Int64
}

// NewStreamTracker returns base with StreamStarted and StreamEnded counted by a
// new StreamTracker.
//
// Pass the returned Metrics to WithMetrics on the Transport and on the Service
// the test uses; one tracker then covers both sides, so a call is live from the
// moment either side reports it until both reports arrive.
//
// base may be the zero Metrics, and its own callbacks still run: the tracker
// counts first and forwards afterwards. Both callbacks run on stream
// goroutines, possibly concurrently, and the counters are the only shared
// state, so NewStreamTracker adds no lock and no ordering requirement of its
// own.
func NewStreamTracker(base Metrics) (Metrics, *StreamTracker) {
	tracker := &StreamTracker{}
	tracked := base
	tracked.StreamStarted = func(info StreamMetrics) {
		tracker.started.Add(1)
		tracker.live.Add(1)
		if base.StreamStarted != nil {
			base.StreamStarted(info)
		}
	}
	tracked.StreamEnded = func(info StreamMetrics, err *connect.Error) {
		tracker.ended.Add(1)
		tracker.live.Add(-1)
		if base.StreamEnded != nil {
			base.StreamEnded(info, err)
		}
	}
	return tracked, tracker
}

// Started reports how many streams started.
func (t *StreamTracker) Started() int64 { return t.started.Load() }

// Ended reports how many streams ended.
func (t *StreamTracker) Ended() int64 { return t.ended.Load() }

// Live reports Started minus Ended: the calls that were created or accepted and
// have not released their resources yet. It reads one counter, so the value is a
// single instant even while calls start and end concurrently.
func (t *StreamTracker) Live() int64 { return t.live.Load() }

// AssertNoLeaks fails the test if a stream started and never ended.
//
// Call it after the calls under test have returned and the transport or service
// has been closed. StreamEnded may run on a cleanup goroutine, so a test that
// closes and checks without waiting can observe a stream that is about to end;
// WaitNoLeaks covers that case.
func (t *StreamTracker) AssertNoLeaks(tb TestingT) {
	tb.Helper()
	if live := t.Live(); live != 0 {
		tb.Fatalf("connectnats: %d stream(s) still live (started %d, ended %d)",
			live, t.Started(), t.Ended())
	}
}

// WaitNoLeaks waits up to timeout for every started stream to end, then fails
// the test the same way AssertNoLeaks does.
func (t *StreamTracker) WaitNoLeaks(tb TestingT, timeout time.Duration) {
	tb.Helper()
	deadline := time.Now().Add(timeout)
	for {
		// A single tracker cannot report more ends than starts, so a
		// non-positive count means the streams are drained. One snapshot per
		// iteration keeps the check and the failure message consistent.
		live := t.Live()
		if live <= 0 {
			return
		}
		if !time.Now().Before(deadline) {
			// Fatalf ends a real *testing.T, but a TestingT that only records
			// the failure returns, so the loop must stop here as well.
			tb.Fatalf("connectnats: %d stream(s) still live after %s (started %d, ended %d)",
				live, timeout, t.Started(), t.Ended())
			return
		}
		time.Sleep(time.Millisecond)
	}
}
