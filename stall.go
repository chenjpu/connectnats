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
	"sync"
	"time"

	"connectrpc.com/connect/v2"
)

// sendStall bounds how long a Send may wait for credit
// (WithSendStallTimeout). It is the per-stream state behind an optional timer:
// zero timeout leaves it unused, so a stream pays nothing unless the option is
// set.
//
// The fields are guarded by the owning stream's mutex. The timer callback takes
// the same mutex before marking the stall expired, so it needs no lock of its
// own and can wake the blocked Send through the stream's condition variable.
type sendStall struct {
	timer *time.Timer
	// generation invalidates callbacks from a timer that was reset before it
	// could run: time.Timer.Stop does not wait for an already-started callback.
	generation uint64
	fired      bool
}

// armLocked starts the timer when the sender is about to block on a full
// window. It is a no-op if the timeout is disabled or a timer is already
// running. The caller must hold mu.
func (st *sendStall) armLocked(timeout time.Duration, mu *sync.Mutex, cond *sync.Cond) {
	if timeout <= 0 || st.timer != nil {
		return
	}
	st.fired = false
	st.generation++
	generation := st.generation
	st.timer = time.AfterFunc(timeout, func() {
		mu.Lock()
		// A reset may have happened between the timer firing and this call
		// acquiring the mutex; only the current generation may report.
		if st.generation == generation {
			st.fired = true
			cond.Broadcast()
		}
		mu.Unlock()
	})
}

// expiredLocked reports whether the timeout passed without the peer making
// progress. The caller must hold mu.
func (st *sendStall) expiredLocked() bool {
	return st.fired
}

// resetLocked stops the timer and clears the expired flag so the next blocked
// Send waits a fresh timeout. It is safe when no timer is armed. The caller
// must hold mu.
//
// Every send path calls this after awaitCredit returns, whether the send made
// progress or gave up. A path that skips it leaves timer non-nil, and the next
// awaitCredit then skips armLocked and can read a stale fired flag, reporting
// ResourceExhausted without having waited a fresh timeout.
func (st *sendStall) resetLocked() {
	st.generation++
	st.fired = false
	if st.timer != nil {
		st.timer.Stop()
		st.timer = nil
	}
}

// awaitCredit blocks until the peer's receive window has room for one more
// message. With a positive timeout, a window that stays full for the whole
// timeout returns CodeResourceExhausted naming peer instead of waiting on the
// peer indefinitely; the call context still ends the wait first if it expires.
// The caller must hold mu, and mu is held again on return.
//
// A nil return means this wait ended, not that credit is available: a broadcast
// from another state change, or a spurious wakeup, also ends it. The caller must
// re-check the window before publishing. A nil return also leaves the stall
// timer armed; the caller stops it with sendStall.resetLocked once the wait made
// progress or the send failed, so the next wait starts from a fresh timeout.
func awaitCredit(mu *sync.Mutex, cond *sync.Cond, stall *sendStall, timeout time.Duration, peer string) error {
	if timeout <= 0 {
		cond.Wait()
		return nil
	}
	stall.armLocked(timeout, mu, cond)
	if stall.expiredLocked() {
		return stalledError(peer, timeout)
	}
	cond.Wait()
	if stall.expiredLocked() {
		return stalledError(peer, timeout)
	}
	return nil
}

// stalledError is the error a Send reports once the stall timeout passes with
// the peer's window still full.
func stalledError(peer string, timeout time.Duration) error {
	return errorf(
		connect.CodeResourceExhausted,
		"send stalled: %s window full for %v",
		peer,
		timeout,
	)
}
