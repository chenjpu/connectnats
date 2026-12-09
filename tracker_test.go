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
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
)

// recorder is a TestingT that records a failure instead of stopping the test,
// so a test can assert on the message the assertion produces.
type recorder struct {
	failed bool
	msg    string
}

func (r *recorder) Helper() {}

func (r *recorder) Fatalf(format string, args ...any) {
	r.failed = true
	r.msg = fmt.Sprintf(format, args...)
}

func TestStreamTrackerCountsAndForwards(t *testing.T) {
	t.Parallel()
	var baseStarted, baseEnded atomic.Int64
	base := Metrics{
		StreamStarted: func(StreamMetrics) { baseStarted.Add(1) },
		StreamEnded:   func(StreamMetrics, *connect.Error) { baseEnded.Add(1) },
	}
	metrics, tracker := NewStreamTracker(base)

	metrics.StreamStarted(StreamMetrics{})
	metrics.StreamStarted(StreamMetrics{})
	if got := tracker.Started(); got != 2 {
		t.Fatalf("Started() = %d, want 2", got)
	}
	if got := tracker.Live(); got != 2 {
		t.Fatalf("Live() = %d, want 2", got)
	}

	metrics.StreamEnded(StreamMetrics{}, connect.NewError(connect.CodeCanceled, "gone"))
	if got := tracker.Ended(); got != 1 {
		t.Fatalf("Ended() = %d, want 1", got)
	}
	if got := tracker.Live(); got != 1 {
		t.Fatalf("Live() = %d, want 1", got)
	}
	if got := baseStarted.Load(); got != 2 {
		t.Fatalf("base StreamStarted calls = %d, want 2", got)
	}
	if got := baseEnded.Load(); got != 1 {
		t.Fatalf("base StreamEnded calls = %d, want 1", got)
	}
}

func TestStreamTrackerWithoutBase(t *testing.T) {
	t.Parallel()
	metrics, tracker := NewStreamTracker(Metrics{})

	metrics.StreamStarted(StreamMetrics{})
	metrics.StreamEnded(StreamMetrics{}, nil)
	if tracker.Started() != 1 || tracker.Ended() != 1 || tracker.Live() != 0 {
		t.Fatalf("counts = %d/%d/%d, want 1/1/0", tracker.Started(), tracker.Ended(), tracker.Live())
	}
}

func TestStreamTrackerKeepsOtherCallbacks(t *testing.T) {
	t.Parallel()
	var ready, blocked atomic.Int64
	base := Metrics{
		StreamReady:   func(StreamMetrics, time.Duration) { ready.Add(1) },
		CreditBlocked: func(StreamMetrics) { blocked.Add(1) },
	}
	metrics, _ := NewStreamTracker(base)
	if metrics.StreamReady == nil || metrics.CreditBlocked == nil {
		t.Fatal("NewStreamTracker dropped a callback it does not track")
	}

	metrics.StreamReady(StreamMetrics{}, time.Millisecond)
	metrics.CreditBlocked(StreamMetrics{})
	if ready.Load() != 1 || blocked.Load() != 1 {
		t.Fatalf("untracked callbacks ran %d/%d times, want 1/1", ready.Load(), blocked.Load())
	}
}

func TestStreamTrackerAssertNoLeaksPassesWhenBalanced(t *testing.T) {
	t.Parallel()
	metrics, tracker := NewStreamTracker(Metrics{})
	metrics.StreamStarted(StreamMetrics{})
	metrics.StreamEnded(StreamMetrics{}, nil)

	rec := &recorder{}
	tracker.AssertNoLeaks(rec)
	if rec.failed {
		t.Fatalf("AssertNoLeaks failed on a balanced tracker: %s", rec.msg)
	}
}

func TestStreamTrackerAssertNoLeaksReportsLiveStreams(t *testing.T) {
	t.Parallel()
	metrics, tracker := NewStreamTracker(Metrics{})
	metrics.StreamStarted(StreamMetrics{})
	metrics.StreamStarted(StreamMetrics{})
	metrics.StreamEnded(StreamMetrics{}, nil)

	rec := &recorder{}
	tracker.AssertNoLeaks(rec)
	if !rec.failed {
		t.Fatal("AssertNoLeaks passed with a live stream")
	}
	for _, want := range []string{"1 stream(s) still live", "started 2, ended 1"} {
		if !strings.Contains(rec.msg, want) {
			t.Fatalf("message %q does not contain %q", rec.msg, want)
		}
	}
}

func TestStreamTrackerWaitNoLeaksWaitsForLateEnd(t *testing.T) {
	t.Parallel()
	metrics, tracker := NewStreamTracker(Metrics{})
	metrics.StreamStarted(StreamMetrics{})
	go func() {
		time.Sleep(20 * time.Millisecond)
		metrics.StreamEnded(StreamMetrics{}, nil)
	}()

	rec := &recorder{}
	tracker.WaitNoLeaks(rec, 5*time.Second)
	if rec.failed {
		t.Fatalf("WaitNoLeaks failed while the stream was still ending: %s", rec.msg)
	}
	if got := tracker.Live(); got != 0 {
		t.Fatalf("Live() = %d after WaitNoLeaks returned, want 0", got)
	}
}

func TestStreamTrackerWaitNoLeaksTimesOut(t *testing.T) {
	t.Parallel()
	metrics, tracker := NewStreamTracker(Metrics{})
	metrics.StreamStarted(StreamMetrics{})

	rec := &recorder{}
	start := time.Now()
	tracker.WaitNoLeaks(rec, 20*time.Millisecond)
	if !rec.failed {
		t.Fatal("WaitNoLeaks passed with a stream that never ends")
	}
	if elapsed := time.Since(start); elapsed < 20*time.Millisecond {
		t.Fatalf("WaitNoLeaks returned after %s, before the timeout", elapsed)
	}
	if !strings.Contains(rec.msg, "still live after") {
		t.Fatalf("message %q does not report the timeout", rec.msg)
	}
}
