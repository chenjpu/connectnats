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
	"container/heap"
	"sync"
	"sync/atomic"
	"time"
)

// activityClock records when one side of a stream last published a frame and
// when it last received one. The keepalive loop reads both from its own
// goroutine, so the per-frame cost is a single atomic store. time.Time is
// stored as Unix nanoseconds; the loop compares it against time.Now().
type activityClock struct {
	sent atomic.Int64
	seen atomic.Int64
}

// start resets both timestamps to now.
func (c *activityClock) start(now time.Time) {
	nanos := now.UnixNano()
	c.sent.Store(nanos)
	c.seen.Store(nanos)
}

// markSent records an outbound frame.
func (c *activityClock) markSent() {
	c.sent.Store(time.Now().UnixNano())
}

// markSeen records an inbound frame.
func (c *activityClock) markSeen() {
	c.seen.Store(time.Now().UnixNano())
}

// load returns the last send and receive times.
func (c *activityClock) load() (sent, seen time.Time) {
	return time.Unix(0, c.sent.Load()), time.Unix(0, c.seen.Load())
}

// keepalivePeer is the per-stream half of the shared keepalive loop. The loop
// calls these methods from its own goroutine and never holds its own lock
// while doing so.
type keepalivePeer interface {
	// keepaliveActivity reports when this side last published a frame and when
	// it last received one.
	keepaliveActivity() (sent, seen time.Time)
	// sendKeepalivePing publishes one ping frame. It reports an error only when
	// the stream can no longer publish at all.
	sendKeepalivePing() error
	// keepaliveExpired releases the stream because the peer stayed silent for
	// the whole timeout.
	keepaliveExpired()
}

// keepaliveEntry is one stream's reservation in the loop's heap. Exactly one
// entry per registered stream is in the heap at a time: a wake either
// reschedules it or drops it. unregister marks it inactive instead of removing
// it, because removing from the middle of a heap needs an index that would have
// to be maintained on every reschedule.
type keepaliveEntry struct {
	loop   *keepaliveLoop
	peer   keepalivePeer
	due    time.Time
	active bool
}

// unregisterKeepalive releases a stream's reservation. It accepts nil so the
// stream cleanup paths never need to branch on keepalive being disabled.
func unregisterKeepalive(entry *keepaliveEntry) {
	if entry == nil {
		return
	}
	entry.loop.unregister(entry)
}

// keepaliveHeap orders entries by their next wake-up time.
type keepaliveHeap []*keepaliveEntry

func (h keepaliveHeap) Len() int           { return len(h) }
func (h keepaliveHeap) Less(i, j int) bool { return h[i].due.Before(h[j].due) }
func (h keepaliveHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

// mustKeepaliveEntry asserts the payload type. The heap only ever stores
// *keepaliveEntry, so a mismatch is an internal invariant violation.
func mustKeepaliveEntry(value any) *keepaliveEntry {
	entry, ok := value.(*keepaliveEntry)
	if !ok {
		panic("connectnats: keepalive heap holds a non-*keepaliveEntry")
	}
	return entry
}

func (h *keepaliveHeap) Push(value any) {
	*h = append(*h, mustKeepaliveEntry(value))
}

func (h *keepaliveHeap) Pop() any {
	old := *h
	last := len(old) - 1
	entry := old[last]
	old[last] = nil
	*h = old[:last]
	return entry
}

// keepaliveLoop bounds how long a stream may stay silent in either direction.
// It owns one min-heap and one goroutine for every stream of a Transport or a
// Service, so an idle deployment pays for one goroutine rather than one per
// stream (design.md §8.3).
//
// The goroutine exists only while at least one stream is registered: an idle
// Transport or Service owns none, and the loop exits when the last stream
// unregisters.
type keepaliveLoop struct {
	interval time.Duration
	timeout  time.Duration

	mu      sync.Mutex
	entries keepaliveHeap
	running bool
	// starts counts the goroutines launched. Tests use it to assert that a
	// thousand streams still share one goroutine.
	starts int
	// wake lets register and unregister interrupt a long sleep.
	wake chan struct{}
}

// newKeepaliveLoop returns nil when keepalive is disabled with (0, 0).
func newKeepaliveLoop(interval, timeout time.Duration) *keepaliveLoop {
	if interval <= 0 || timeout <= 0 {
		return nil
	}
	return &keepaliveLoop{
		interval: interval,
		timeout:  timeout,
		wake:     make(chan struct{}, 1),
	}
}

// register adds peer to the loop and starts the goroutine if needed. A nil
// loop is disabled and returns a nil entry, so callers never need to branch.
func (l *keepaliveLoop) register(peer keepalivePeer) *keepaliveEntry {
	if l == nil {
		return nil
	}
	entry := &keepaliveEntry{
		loop:   l,
		peer:   peer,
		due:    time.Now().Add(l.interval),
		active: true,
	}
	l.mu.Lock()
	heap.Push(&l.entries, entry)
	if !l.running {
		l.running = true
		l.starts++
		go l.run()
	}
	l.mu.Unlock()
	l.notify()
	return entry
}

// unregister removes entry from the loop. It is safe to call with a nil entry
// or a nil loop, and it is idempotent.
func (l *keepaliveLoop) unregister(entry *keepaliveEntry) {
	if l == nil || entry == nil {
		return
	}
	l.mu.Lock()
	entry.active = false
	l.mu.Unlock()
	// Wake the loop so it can exit promptly when this was the last stream.
	l.notify()
}

// notify wakes the loop without blocking if a wake is already pending.
func (l *keepaliveLoop) notify() {
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

// isRunning reports whether the loop goroutine is alive. Tests use it to check
// that the goroutine exits once the last stream unregisters.
func (l *keepaliveLoop) isRunning() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.running
}

// run wakes the earliest stream, sends pings, and declares silent peers dead
// until no active entry is left.
func (l *keepaliveLoop) run() {
	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		<-timer.C
	}
	defer timer.Stop()
	for {
		l.mu.Lock()
		for len(l.entries) > 0 && !l.entries[0].active {
			heap.Pop(&l.entries)
		}
		if len(l.entries) == 0 {
			l.running = false
			l.mu.Unlock()
			return
		}
		due := l.entries[0].due
		l.mu.Unlock()

		wait := time.Until(due)
		if wait < 0 {
			wait = 0
		}
		timer.Reset(wait)
		select {
		case <-timer.C:
			l.step(time.Now())
		case <-l.wake:
			// Recompute the earliest deadline, possibly after an unregister
			// emptied the heap.
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
	}
}

// step processes the earliest entry if it is due: it pings an idle stream,
// declares a silent peer dead, or reschedules the entry for the activity that
// happened since it was queued.
func (l *keepaliveLoop) step(now time.Time) {
	l.mu.Lock()
	for len(l.entries) > 0 && !l.entries[0].active {
		heap.Pop(&l.entries)
	}
	if len(l.entries) == 0 || l.entries[0].due.After(now) {
		l.mu.Unlock()
		return
	}
	entry := mustKeepaliveEntry(heap.Pop(&l.entries))
	l.mu.Unlock()

	sent, seen := entry.peer.keepaliveActivity()
	if !now.Before(seen.Add(l.timeout)) {
		entry.peer.keepaliveExpired()
		return
	}
	if !now.Before(sent.Add(l.interval)) {
		// The stream published nothing for a whole interval, so the peer has
		// no other evidence that this side is alive.
		if err := entry.peer.sendKeepalivePing(); err != nil {
			entry.peer.keepaliveExpired()
			return
		}
		sent, seen = entry.peer.keepaliveActivity()
	}
	due := sent.Add(l.interval)
	if expire := seen.Add(l.timeout); expire.Before(due) {
		// The peer's silence runs out before the next ping is due, so the
		// loop has to wake for the timeout first.
		due = expire
	}
	l.mu.Lock()
	if entry.active {
		entry.due = due
		heap.Push(&l.entries, entry)
	}
	l.mu.Unlock()
}
