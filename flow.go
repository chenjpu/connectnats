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

import "connectrpc.com/connect/v2"

// sendWindow is the sender half of one direction's message-count window. The
// peer advertises how many un-consumed messages it can buffer; this side keeps
// publishing while sent-consumed stays below that limit.
type sendWindow struct {
	limit    int // peer's window; 0 means unlimited
	sent     int64
	consumed int64
}

// canSend reports whether one more message fits in the peer's window.
func (w *sendWindow) canSend() bool {
	if w.limit <= 0 {
		return true
	}
	return w.sent-w.consumed < int64(w.limit)
}

// recordSent accounts for a published message, including the one embedded in
// an open frame.
func (w *sendWindow) recordSent() {
	w.sent++
}

// recordConsumed merges a Connect-Consumed value. Credits are cumulative, so
// the merge is idempotent and out-of-order or duplicated values are harmless;
// it reports true when the peer made progress, which wakes a blocked sender.
//
// A value above sent is a protocol violation, not a harmless duplicate:
// Connect-Consumed acknowledges messages this side already published, so a
// legal peer cannot acknowledge more. Without the bound a single fabricated
// value makes sent-consumed hugely negative, disabling the send window, and on
// the server every subsequent increment would also refresh the idle bound
// forever. DataLoss matches §8.3, which uses the same code when a peer exceeds
// the advertised receive window.
func (w *sendWindow) recordConsumed(value int64) (bool, error) {
	if value > w.sent {
		return false, errorf(
			connect.CodeDataLoss,
			"%s %d exceeds the %d messages sent in this direction",
			headerConsumed,
			value,
			w.sent,
		)
	}
	if value <= w.consumed {
		return false, nil
	}
	w.consumed = value
	return true, nil
}

// recvWindow is the receiver half of one direction's message-count window.
type recvWindow struct {
	limit        int // window advertised to the peer; 0 means unlimited
	received     int64
	dequeued     int64
	lastCredited int64
}

// accept accounts for a message taken off the wire. A peer that sends past the
// advertised window is violating flow control; the loss is detected here
// rather than suffered silently by the NATS subscription.
func (w *recvWindow) accept() error {
	w.received++
	if w.limit > 0 && w.received-w.dequeued > int64(w.limit) {
		return errorf(
			connect.CodeDataLoss,
			"peer exceeded window: received %d, consumed %d, window %d",
			w.received,
			w.dequeued,
			w.limit,
		)
	}
	return nil
}

// dequeue accounts for a message handed to the application.
func (w *recvWindow) dequeue() {
	w.dequeued++
}

// creditDue reports whether a stand-alone credit frame should be published now
// and what cumulative value it should carry. Below the threshold the value
// rides on the next outbound frame instead (protocol.md §8.3).
func (w *recvWindow) creditDue() (int64, bool) {
	if w.limit <= 0 {
		// The peer advertised an unlimited window, so it never blocks on flow
		// control and no credit is needed (protocol.md §8.3).
		return 0, false
	}
	if w.dequeued == w.lastCredited {
		return 0, false
	}
	threshold := int64(w.limit / 2)
	if threshold < 1 {
		threshold = 1
	}
	if w.dequeued-w.lastCredited < threshold {
		return 0, false
	}
	return w.dequeued, true
}

// outstandingCredit reports whether Connect-Consumed must ride on the next
// outbound frame. An unlimited window needs no credit at all.
func (w *recvWindow) outstandingCredit() bool {
	return w.limit > 0 && w.dequeued > w.lastCredited
}

// markCredited records the cumulative value most recently advertised, so a
// piggybacked credit and a stand-alone credit never double count.
func (w *recvWindow) markCredited(value int64) {
	if value > w.lastCredited {
		w.lastCredited = value
	}
}

// stampOutstandingCredit writes the cumulative credit that has not been
// advertised yet onto frame and reports the value to commit once the publish
// succeeds. A failed publish must leave the credit outstanding, so the caller
// records it only afterwards (protocol.md §8.3).
func (w *recvWindow) stampOutstandingCredit(frame *frame) (int64, bool) {
	if !w.outstandingCredit() {
		return 0, false
	}
	setHeaderInt(frame.header, headerConsumed, w.dequeued)
	return w.dequeued, true
}

// streamBudget bounds the payload bytes one stream buffers before the
// application consumes them. A zero limit disables the check.
type streamBudget struct {
	limit int
}

// admit reports whether adding more bytes to pending would stay within the
// limit. The caller passes the bytes already buffered; the subtraction form
// avoids overflowing pending+adding on 32-bit platforms.
func (b streamBudget) admit(pending, adding int) error {
	if b.limit <= 0 || adding <= b.limit-pending {
		return nil
	}
	return errorf(
		connect.CodeResourceExhausted,
		"stream buffered %d bytes, adding %d exceeds the configured max %d",
		pending,
		adding,
		b.limit,
	)
}

// seqGate enforces the strictly increasing message numbering of one direction.
type seqGate struct {
	want int64
}

// newSeqGate returns a gate expecting the first message to carry start. start
// is 2 when the open frame embedded the first message, 1 otherwise.
func newSeqGate(start int64) seqGate {
	return seqGate{want: start}
}

// check verifies seq and advances the gate. core NATS is at-most-once, so a gap
// means a message was dropped in flight: the stream is unrecoverable and the
// caller must fail with the returned error.
func (g *seqGate) check(seq int64) error {
	if seq != g.want {
		return errorf(
			connect.CodeDataLoss,
			"sequence gap: want %d, received %d",
			g.want,
			seq,
		)
	}
	g.want++
	return nil
}
