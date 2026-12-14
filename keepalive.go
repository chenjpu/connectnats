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
	"container/heap"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// keepaliveEpoch is the origin for every activity stamp. Stamps are elapsed
// time since this instant rather than wall-clock readings: time.Since keeps the
// monotonic clock reading when the platform has one, so a system clock jump
// (NTP, a VM snapshot restore) cannot make a healthy stream look silent or
// postpone an expiry by hours. Only the process uptime bounds a stamp, which is
// exactly the horizon a live stream can have.
var keepaliveEpoch = time.Now()

// activityClock records how long ago one side of a stream last published a frame
// and last received one. The keepalive loop reads both from its own goroutine,
// so the per-frame cost is a single atomic store.
type activityClock struct {
	sent atomic.Int64
	seen atomic.Int64
}

// start resets both stamps to now.
func (c *activityClock) start(now time.Time) {
	stamp := now.Sub(keepaliveEpoch)
	c.sent.Store(int64(stamp))
	c.seen.Store(int64(stamp))
}

// markSent records an outbound frame.
func (c *activityClock) markSent() {
	c.sent.Store(int64(time.Since(keepaliveEpoch)))
}

// markSeen records an inbound frame.
func (c *activityClock) markSeen() {
	c.seen.Store(int64(time.Since(keepaliveEpoch)))
}

// load returns how long ago the last send and receive happened.
func (c *activityClock) load() (sent, seen time.Duration) {
	return time.Duration(c.sent.Load()), time.Duration(c.seen.Load())
}

// errPingDeferred reports that a keepalive ping could not take the stream's send
// lock, so nothing was published. It is not a dead peer and it must not advance
// the send clock: the loop retries soon instead of waiting a whole interval,
// because a stream that mostly receives (and therefore never publishes on its
// own) still has to prove it is alive within the peer's timeout.
var errPingDeferred = errors.New("keepalive: ping deferred")

// keepalivePeer is the per-stream half of the shared keepalive loop. The loop
// calls these methods from its own goroutine and never holds its own lock
// while doing so.
type keepalivePeer interface {
	// keepaliveActivity reports how long ago this side last published a frame
	// and last received one.
	keepaliveActivity() (sent, seen time.Duration)
	// keepaliveIdle reports how long ago the stream last made progress. ok is
	// false when the stream does not enable the idle bound.
	keepaliveIdle() (idle time.Duration, ok bool)
	// sendKeepalivePing publishes one ping frame. It returns errPingDeferred
	// when the stream was busy, and any other error only when the stream can
	// no longer publish at all.
	sendKeepalivePing() error
	// keepaliveExpired releases the stream because the peer stayed silent for
	// the whole timeout.
	keepaliveExpired()
	// keepaliveIdleExpired ends the stream because it made no progress for the
	// whole idle timeout. The peer is alive, so the server reports
	// DeadlineExceeded instead of vanishing.
	keepaliveIdleExpired()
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

// keepaliveLoop bounds how long a stream may stay silent in either direction
// and, when idle is set, how long it may go without progress. It owns one
// min-heap and one goroutine for every stream of a Transport or a Service, so an
// idle deployment pays for one goroutine rather than one per stream
// (design.md §8.3).
//
// The goroutine exists only while at least one stream is registered: an idle
// Transport or Service owns none, and the loop exits when the last stream
// unregisters.
type keepaliveLoop struct {
	// interval and timeout drive ping scheduling and peer liveness; both are
	// zero when keepalive is disabled. idle is the optional no-progress bound,
	// zero when disabled.
	interval time.Duration
	timeout  time.Duration
	idle     time.Duration

	mu      sync.Mutex
	entries keepaliveHeap
	running bool
	// starts counts the goroutines launched. Tests use it to assert that a
	// thousand streams still share one goroutine.
	starts int
	// wake lets register and unregister interrupt a long sleep.
	wake chan struct{}
}

// newKeepaliveLoop returns nil when nothing is enabled. Keepalive needs both
// bounds; the idle timeout can be enabled on its own, so a service that turns
// keepalive off still reaps a stream that stops making progress.
func newKeepaliveLoop(interval, timeout, idle time.Duration) *keepaliveLoop {
	if interval <= 0 && timeout <= 0 && idle <= 0 {
		return nil
	}
	return &keepaliveLoop{
		interval: interval,
		timeout:  timeout,
		idle:     idle,
		wake:     make(chan struct{}, 1),
	}
}

// firstDeadline is the shortest enabled bound, used to schedule a new entry.
func (l *keepaliveLoop) firstDeadline() time.Duration {
	first := l.interval
	for _, candidate := range [...]time.Duration{l.timeout, l.idle} {
		if candidate > 0 && (first <= 0 || candidate < first) {
			first = candidate
		}
	}
	return first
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
		due:    time.Now().Add(l.firstDeadline()),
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
//
// The peer reference is dropped under the lock so a finished stream is not kept
// alive by its heap entry. step takes the reference while it holds the lock, so
// it never dereferences a cleared field.
func (l *keepaliveLoop) unregister(entry *keepaliveEntry) {
	if l == nil || entry == nil {
		return
	}
	l.mu.Lock()
	entry.active = false
	entry.peer = nil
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
// declares a silent peer dead, ends a stream that made no progress, or
// reschedules the entry for the activity that happened since it was queued.
//
//nolint:gocyclo // one branch per due-entry outcome; each shares the same heap pop and reschedule.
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
	// Read the peer while the lock still protects it: unregister clears the
	// field, and a popped entry must not dereference it afterwards.
	peer := entry.peer
	l.mu.Unlock()
	if peer == nil {
		return
	}

	elapsed := now.Sub(keepaliveEpoch)
	sent, seen := peer.keepaliveActivity()
	if l.timeout > 0 && elapsed-seen >= l.timeout {
		peer.keepaliveExpired()
		return
	}
	if l.idle > 0 {
		if progress, ok := peer.keepaliveIdle(); ok && elapsed-progress >= l.idle {
			peer.keepaliveIdleExpired()
			return
		}
	}
	if l.interval > 0 && elapsed-sent >= l.interval {
		// The stream published nothing for a whole interval, so the peer has
		// no other evidence that this side is alive. A busy stream defers the
		// ping without touching the clock; retrying soon is what keeps a
		// receive-only stream from being declared dead by its peer, since such
		// a stream never refreshes the clock through its own sends.
		err := peer.sendKeepalivePing()
		if errors.Is(err, errPingDeferred) {
			l.deferPing(entry, peer, now, elapsed, seen)
			return
		}
		if err != nil {
			peer.keepaliveExpired()
			return
		}
		sent, seen = peer.keepaliveActivity()
	}
	var due time.Time
	consider := func(d time.Duration) {
		if d <= 0 {
			return
		}
		candidate := now.Add(d)
		if due.IsZero() || candidate.Before(due) {
			due = candidate
		}
	}
	if l.interval > 0 {
		consider(l.interval - (elapsed - sent))
	}
	if l.timeout > 0 {
		consider(l.timeout - (elapsed - seen))
	}
	if l.idle > 0 {
		if progress, ok := peer.keepaliveIdle(); ok {
			consider(l.idle - (elapsed - progress))
		}
	}
	if due.IsZero() {
		return
	}
	l.mu.Lock()
	if entry.active {
		entry.due = due
		heap.Push(&l.entries, entry)
	}
	l.mu.Unlock()
}

// deferPing reschedules a deferred ping. It retries soon, but never later than
// the timeout or idle deadline the entry already had: a retry interval longer
// than the remaining budget would postpone expiry by up to one interval and
// delay the reclamation of an idle stream.
func (l *keepaliveLoop) deferPing(
	entry *keepaliveEntry,
	peer keepalivePeer,
	now time.Time,
	elapsed, seen time.Duration,
) {
	due := now.Add(l.pingRetryInterval())
	if l.timeout > 0 {
		if candidate := now.Add(l.timeout - (elapsed - seen)); candidate.Before(due) {
			due = candidate
		}
	}
	if l.idle > 0 {
		if progress, ok := peer.keepaliveIdle(); ok {
			if candidate := now.Add(l.idle - (elapsed - progress)); candidate.Before(due) {
				due = candidate
			}
		}
	}
	l.mu.Lock()
	if entry.active {
		entry.due = due
		heap.Push(&l.entries, entry)
	}
	l.mu.Unlock()
}

// pingRetryInterval bounds how soon a deferred ping is retried. The cap keeps a
// long interval from delaying the retry by seconds, and the floor keeps a very
// short interval from spinning the shared goroutine.
func (l *keepaliveLoop) pingRetryInterval() time.Duration {
	retry := l.interval / 4
	if retry > time.Second {
		retry = time.Second
	}
	if retry < 10*time.Millisecond {
		retry = 10 * time.Millisecond
	}
	return retry
}
