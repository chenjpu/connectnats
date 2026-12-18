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
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeKeepalivePeer stands in for a stream in the loop's unit tests. Its clocks
// are real activityClock values, so the loop reads them exactly as it reads a
// stream's.
type fakeKeepalivePeer struct {
	clock      activityClock
	progress   activityClock
	idle       bool
	pings      atomic.Int32
	pingErr    error
	deferPings atomic.Int32

	expired     chan struct{}
	expiredOnce sync.Once

	idleExpired     chan struct{}
	idleExpiredOnce sync.Once
}

func newFakeKeepalivePeer() *fakeKeepalivePeer {
	peer := &fakeKeepalivePeer{
		expired:     make(chan struct{}),
		idleExpired: make(chan struct{}),
	}
	peer.clock.start(time.Now())
	peer.progress.start(time.Now())
	return peer
}

func (p *fakeKeepalivePeer) keepaliveActivity() (sent, seen time.Duration) {
	return p.clock.load()
}

func (p *fakeKeepalivePeer) keepaliveIdle() (time.Duration, bool) {
	if !p.idle {
		return 0, false
	}
	sent, seen := p.progress.load()
	if seen > sent {
		return seen, true
	}
	return sent, true
}

func (p *fakeKeepalivePeer) sendKeepalivePing() error {
	if p.pingErr != nil {
		return p.pingErr
	}
	if p.deferPings.Load() > 0 {
		p.deferPings.Add(-1)
		return errPingDeferred
	}
	p.pings.Add(1)
	p.clock.markSent()
	return nil
}

func (p *fakeKeepalivePeer) keepaliveExpired() {
	p.expiredOnce.Do(func() { close(p.expired) })
}

func (p *fakeKeepalivePeer) keepaliveIdleExpired() {
	p.idleExpiredOnce.Do(func() { close(p.idleExpired) })
}

func TestKeepaliveDisabled(t *testing.T) {
	t.Parallel()
	loop := newKeepaliveLoop(0, 0, 0)
	if loop != nil {
		t.Fatal("newKeepaliveLoop(0, 0, 0) should disable keepalive")
	}
	entry := loop.register(newFakeKeepalivePeer())
	if entry != nil {
		t.Fatal("register on a disabled loop should return nil")
	}
	unregisterKeepalive(entry) // must not panic
}

// TestKeepaliveOneGoroutineForManyStreams is M6-T5: a thousand idle streams
// share one loop goroutine, and the goroutine exits with the last stream.
func TestKeepaliveOneGoroutineForManyStreams(t *testing.T) {
	t.Parallel()
	loop := newKeepaliveLoop(time.Hour, 2*time.Hour, 0)
	peers := make([]*fakeKeepalivePeer, 1000)
	entries := make([]*keepaliveEntry, len(peers))
	for i := range peers {
		peers[i] = newFakeKeepalivePeer()
		entries[i] = loop.register(peers[i])
	}
	loop.mu.Lock()
	starts := loop.starts
	loop.mu.Unlock()
	if starts != 1 {
		t.Fatalf("loop started %d goroutines, want 1", starts)
	}
	if !loop.isRunning() {
		t.Fatal("loop should be running while streams are registered")
	}
	for _, entry := range entries {
		unregisterKeepalive(entry)
	}
	eventually(t, 2*time.Second, "the loop to exit", func() bool { return !loop.isRunning() })
}

// TestKeepalivePingsIdleStream is M6-T5's wake-up path: an idle stream gets a
// ping once per interval, and the ping itself counts as activity.
func TestKeepalivePingsIdleStream(t *testing.T) {
	t.Parallel()
	loop := newKeepaliveLoop(20*time.Millisecond, time.Minute, 0)
	peer := newFakeKeepalivePeer()
	entry := loop.register(peer)
	t.Cleanup(func() { unregisterKeepalive(entry) })

	eventually(t, 2*time.Second, "two pings", func() bool { return peer.pings.Load() >= 2 })
	select {
	case <-peer.expired:
		t.Fatal("a pinging stream must not expire")
	case <-time.After(50 * time.Millisecond):
	}
}

// TestKeepaliveRecentActivityDefersPing checks the other half of the interval
// rule: a stream that keeps publishing needs no ping.
func TestKeepaliveRecentActivityDefersPing(t *testing.T) {
	t.Parallel()
	loop := newKeepaliveLoop(300*time.Millisecond, time.Minute, 0)
	peer := newFakeKeepalivePeer()
	entry := loop.register(peer)
	t.Cleanup(func() { unregisterKeepalive(entry) })

	// Keep marking activity for well over two intervals; the interval leaves
	// enough room for a stalled goroutine under -race and parallel tests not to
	// produce a spurious ping.
	for deadline := time.Now().Add(700 * time.Millisecond); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		peer.clock.markSent()
	}
	if pings := peer.pings.Load(); pings != 0 {
		t.Fatalf("stream published traffic but received %d pings", pings)
	}
	eventually(t, 2*time.Second, "a ping after the stream went idle", func() bool {
		return peer.pings.Load() > 0
	})
}

// TestKeepaliveExpiresSilentPeer is M6-T6 at the loop level: a peer that never
// sends anything is declared dead after exactly one timeout, even though this
// side keeps pinging.
func TestKeepaliveExpiresSilentPeer(t *testing.T) {
	t.Parallel()
	loop := newKeepaliveLoop(20*time.Millisecond, 500*time.Millisecond, 0)
	peer := newFakeKeepalivePeer()
	entry := loop.register(peer)
	t.Cleanup(func() { unregisterKeepalive(entry) })

	select {
	case <-peer.expired:
	case <-time.After(2 * time.Second):
		t.Fatal("silent peer was never declared dead")
	}
	if pings := peer.pings.Load(); pings == 0 {
		t.Fatal("the loop should have pinged while waiting for the timeout")
	}
}

// TestKeepaliveStampsAreElapsedDurations pins the monotonic form: activity is
// stored as elapsed time, not as a wall-clock instant, so the loop never mixes
// a wall reading with a monotonic one.
func TestKeepaliveStampsAreElapsedDurations(t *testing.T) {
	t.Parallel()
	var clock activityClock
	// Stamps are elapsed time since the package-level epoch, so their absolute
	// value grows with the test binary's uptime. Compare them with the elapsed
	// time around start rather than assuming the process is still under a
	// minute old (which fails from later rounds of -count=5).
	before := time.Since(keepaliveEpoch)
	clock.start(time.Now())
	after := time.Since(keepaliveEpoch)
	sent, seen := clock.load()
	for name, stamp := range map[string]time.Duration{"sent": sent, "seen": seen} {
		if stamp < before || stamp > after {
			t.Fatalf("%s stamp = %v, want elapsed time in [%v, %v]", name, stamp, before, after)
		}
	}
	time.Sleep(2 * time.Millisecond)
	clock.markSent()
	if marked, _ := clock.load(); marked < sent+time.Millisecond {
		t.Fatalf("sent stamp = %v after a 2ms pause, want at least %v", marked, sent+time.Millisecond)
	}
}

// TestKeepaliveUnregisterReleasesPeer pins the bookkeeping fix: a finished
// stream must not stay referenced by its heap entry.
func TestKeepaliveUnregisterReleasesPeer(t *testing.T) {
	t.Parallel()
	loop := newKeepaliveLoop(time.Hour, 2*time.Hour, 0)
	entry := loop.register(newFakeKeepalivePeer())
	unregisterKeepalive(entry)

	loop.mu.Lock()
	peer, active := entry.peer, entry.active
	loop.mu.Unlock()
	if peer != nil {
		t.Fatal("unregister kept the finished stream referenced")
	}
	if active {
		t.Fatal("unregister left the entry active")
	}
	eventually(t, 2*time.Second, "the loop to exit", func() bool { return !loop.isRunning() })
}

// TestKeepaliveIdleReapsPingOnlyPeer is the loop half of WithStreamIdleTimeout:
// pings refresh the frame clock but not progress, so a stream that only pings
// is reaped by the idle bound instead of the liveness bound.
func TestKeepaliveIdleReapsPingOnlyPeer(t *testing.T) {
	t.Parallel()
	loop := newKeepaliveLoop(20*time.Millisecond, time.Minute, 400*time.Millisecond)
	peer := newFakeKeepalivePeer()
	peer.idle = true
	entry := loop.register(peer)
	t.Cleanup(func() { unregisterKeepalive(entry) })

	select {
	case <-peer.idleExpired:
	case <-time.After(2 * time.Second):
		t.Fatal("a ping-only stream was never reaped by the idle bound")
	}
	select {
	case <-peer.expired:
		t.Fatal("the idle bound must not impersonate a silent peer")
	default:
	}
	if pings := peer.pings.Load(); pings == 0 {
		t.Fatal("the loop should have pinged before the idle bound fired")
	}
}

// TestKeepaliveIdleSurvivesProgress is the other half: progress keeps the
// stream alive even though the liveness clock alone would allow it to stay
// registered.
func TestKeepaliveIdleSurvivesProgress(t *testing.T) {
	t.Parallel()
	loop := newKeepaliveLoop(20*time.Millisecond, time.Minute, 300*time.Millisecond)
	peer := newFakeKeepalivePeer()
	peer.idle = true
	entry := loop.register(peer)
	t.Cleanup(func() { unregisterKeepalive(entry) })

	// Run for more than twice the idle bound while refreshing progress. The
	// 300ms bound keeps a scheduling stall under -race and parallel tests from
	// turning this into a spurious reaping.
	for deadline := time.Now().Add(700 * time.Millisecond); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		peer.progress.markSeen()
	}
	select {
	case <-peer.idleExpired:
		t.Fatal("a stream that kept making progress was reaped")
	default:
	}
}

// TestKeepalivePingSkipsBlockedSender pins the try-lock: the shared loop must
// not queue behind a stream whose send path holds the lock. The old blocking
// lock made one slow stream delay every other stream's keepalive. A deferred
// ping must also leave the send clock alone, or the loop would believe it
// already proved liveness (N1).
func TestKeepalivePingSkipsBlockedSender(t *testing.T) {
	t.Parallel()
	for name, newStream := range map[string]func() (
		send func() error,
		clock func() (time.Duration, time.Duration),
		unlock func(),
	){
		"client": func() (func() error, func() (time.Duration, time.Duration), func()) {
			stream := &clientStream{}
			stream.mu.Lock()
			return stream.sendKeepalivePing, stream.clock.load, stream.mu.Unlock
		},
		"server": func() (func() error, func() (time.Duration, time.Duration), func()) {
			stream := &serverStream{}
			stream.mu.Lock()
			return stream.sendKeepalivePing, stream.clock.load, stream.mu.Unlock
		},
	} {
		t.Run(name, func(t *testing.T) {
			send, clock, unlock := newStream()
			defer unlock()
			before, _ := clock()
			done := make(chan error, 1)
			go func() { done <- send() }()
			select {
			case err := <-done:
				if !errors.Is(err, errPingDeferred) {
					t.Fatalf("sendKeepalivePing = %v, want errPingDeferred", err)
				}
			case <-time.After(time.Second):
				t.Fatal("sendKeepalivePing blocked behind the send lock")
			}
			if after, _ := clock(); after != before {
				t.Fatalf("a deferred ping advanced the send clock: %v -> %v", before, after)
			}
		})
	}
}

// TestKeepaliveDeferredPingReschedulesSoon is N1's loop half: a deferred ping
// must not count as sent, must not be treated as a dead peer, and must put the
// entry back on the heap well before the next full interval.
func TestKeepaliveDeferredPingReschedulesSoon(t *testing.T) {
	t.Parallel()
	const interval = 30 * time.Second
	loop := &keepaliveLoop{interval: interval, timeout: time.Hour, wake: make(chan struct{}, 1)}
	peer := newFakeKeepalivePeer()
	// Fix the send stamp relative to the epoch instead of the wall clock, so the
	// test does not depend on how long the rest of the package has been running.
	peer.clock.start(keepaliveEpoch.Add(time.Second))
	peer.deferPings.Store(1)
	entry := &keepaliveEntry{loop: loop, peer: peer, active: true}
	loop.entries = append(loop.entries, entry)

	now := keepaliveEpoch.Add(interval + 2*time.Second)
	loop.step(now)

	if got := peer.pings.Load(); got != 0 {
		t.Fatalf("a deferred ping counted as %d sent pings", got)
	}
	select {
	case <-peer.expired:
		t.Fatal("a deferred ping was treated as a dead peer")
	default:
	}

	loop.mu.Lock()
	due, active := entry.due, entry.active
	loop.mu.Unlock()
	if !active {
		t.Fatal("the entry was dropped after a deferred ping")
	}
	if want := now.Add(loop.pingRetryInterval()); !due.Equal(want) {
		t.Fatalf("retry due in %v, want %v", due.Sub(now), want.Sub(now))
	}
	if retry := loop.pingRetryInterval(); retry >= interval {
		t.Fatalf("retry interval %v is not shorter than the ping interval %v", retry, interval)
	}
}
