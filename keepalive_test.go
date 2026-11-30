// Copyright 2026 The Connect Authors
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
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeKeepalivePeer stands in for a stream in the loop's unit tests. Its clocks
// are real activityClock values, so the loop reads them exactly as it reads a
// stream's.
type fakeKeepalivePeer struct {
	clock   activityClock
	pings   atomic.Int32
	pingErr error

	expired     chan struct{}
	expiredOnce sync.Once
}

func newFakeKeepalivePeer() *fakeKeepalivePeer {
	peer := &fakeKeepalivePeer{expired: make(chan struct{})}
	peer.clock.start(time.Now())
	return peer
}

func (p *fakeKeepalivePeer) keepaliveActivity() (sent, seen time.Time) {
	return p.clock.load()
}

func (p *fakeKeepalivePeer) sendKeepalivePing() error {
	if p.pingErr != nil {
		return p.pingErr
	}
	p.pings.Add(1)
	p.clock.markSent()
	return nil
}

func (p *fakeKeepalivePeer) keepaliveExpired() {
	p.expiredOnce.Do(func() { close(p.expired) })
}

func TestKeepaliveDisabled(t *testing.T) {
	t.Parallel()
	loop := newKeepaliveLoop(0, 0)
	if loop != nil {
		t.Fatal("newKeepaliveLoop(0, 0) should disable keepalive")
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
	loop := newKeepaliveLoop(time.Hour, 2*time.Hour)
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
	loop := newKeepaliveLoop(20*time.Millisecond, time.Minute)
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
	loop := newKeepaliveLoop(100*time.Millisecond, time.Minute)
	peer := newFakeKeepalivePeer()
	entry := loop.register(peer)
	t.Cleanup(func() { unregisterKeepalive(entry) })

	for deadline := time.Now().Add(250 * time.Millisecond); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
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
	loop := newKeepaliveLoop(20*time.Millisecond, 80*time.Millisecond)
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
