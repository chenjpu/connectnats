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

// maxRetainedQueueSlots bounds the backing array popLocked keeps after the
// queue drains. Keeping a small array lets the next message reuse it, but an
// array sized by a one-off burst would otherwise stay allocated for the rest of
// a long-lived stream. A slot is about 32 bytes and is not counted by
// WithStreamMaxBytes, which bounds payload bytes only, so a burst of tiny
// messages can retain far more than the byte budget suggests (ADR-075).
const maxRetainedQueueSlots = 1024

// recvFlow is one stream's receive direction: the wire sequence gate, the
// advertised message window, the byte budget, and the queue the application
// drains. The client and the server instantiate the same shape; only the owner
// differs (response messages on the client, request messages on the server).
//
// recvFlow owns no lock. Every field is guarded by the owning stream's mu, and
// the Locked suffix on each method is that contract. The caller keeps its own
// termination semantics — the client aborts, the server terminates — so nothing
// here calls back into the stream, allocates a closure, or unlocks.
type recvFlow struct {
	seqGate
	recvWindow

	pending []streamMessage
	// head is the index of the oldest queued message; pending[head:] are the
	// undelivered ones. Popping only advances head, and queueLocked compacts
	// (or, when nothing was consumed, grows) so the array tracks the queued
	// messages instead of the number of frames the stream has received.
	head   int
	bytes  int
	budget streamBudget

	// finalMessages and finalBytes snapshot the queue before a termination path
	// drops it, so StreamEnded can report what was never consumed. captured
	// guards the one-shot copy.
	finalMessages int
	finalBytes    int
	captured      bool
}

// newRecvFlow builds the receive direction. window is what this side advertises
// to the peer (0 means unlimited), maxBytes bounds the buffered payload, and
// startSeq is 2 when the first message rode on the open frame.
func newRecvFlow(window, maxBytes int, startSeq int64) recvFlow {
	return recvFlow{
		seqGate:    newSeqGate(startSeq),
		recvWindow: recvWindow{limit: window},
		budget:     streamBudget{limit: maxBytes},
	}
}

// seedLocked queues the message that rode on the open frame. The message is
// sequence 1 (so newRecvFlow was built with startSeq 2) and occupies one slot of
// the receive window, exactly as it does on the sender side. It is not measured
// against the stream budget: the open frame predates the stream and was already
// bounded by the NATS max payload.
func (f *recvFlow) seedLocked(payload []byte, compressed bool) {
	f.received++
	f.queueLocked(streamMessage{raw: payload, compressed: compressed})
	f.bytes += len(payload)
}

// admitLocked accounts for one message taken off the wire, in the protocol's
// order: a sequence gap is reported before a window violation, and nothing is
// queued or counted when either check fails. The caller must hold mu.
func (f *recvFlow) admitLocked(seq int64, payload []byte, compressed bool) error {
	if err := f.check(seq); err != nil {
		return err
	}
	if err := f.accept(); err != nil {
		return err
	}
	if err := f.budget.admit(f.bytes, len(payload)); err != nil {
		return err
	}
	f.queueLocked(streamMessage{raw: payload, compressed: compressed})
	f.bytes += len(payload)
	return nil
}

// queueLocked appends one message. When the slice is full it first compacts the
// live entries to the front if any head slots were consumed; growing instead
// would make the array follow the number of frames received rather than the
// number of frames waiting. Compaction only runs when the queue is full, so its
// cost is amortized over the pops that freed the slots.
func (f *recvFlow) queueLocked(message streamMessage) {
	if len(f.pending) == cap(f.pending) && f.head > 0 {
		live := copy(f.pending, f.pending[f.head:])
		clear(f.pending[live:])
		f.pending = f.pending[:live]
		f.head = 0
	}
	f.pending = append(f.pending, message)
}

// popLocked removes the head message and accounts for the consumer side of the
// window. It reports the cumulative credit that became due, if any; the caller
// publishes that credit after unlocking. The caller must hold mu and have
// checked that the queue is not empty.
func (f *recvFlow) popLocked() (streamMessage, int64, bool) {
	message := f.pending[f.head]
	f.pending[f.head] = streamMessage{}
	f.head++
	if f.head == len(f.pending) {
		// The queue drained. Keep a small array for the next message, but drop
		// one sized by a burst: the payload is already cleared, yet the array
		// itself would stay reachable through the stream (ADR-075).
		if cap(f.pending) > maxRetainedQueueSlots {
			f.pending = nil
		} else {
			f.pending = f.pending[:0]
		}
		f.head = 0
	}
	f.bytes -= len(message.raw)
	f.dequeue()
	credit, due := f.creditDue()
	return message, credit, due
}

// clearLocked drops the queue of a locally terminated stream. It deliberately
// leaves the window counters alone: the peer is never told about this call
// again, and rolling received/dequeued back would be a write nobody reads
// (state-invariants.md D-1).
func (f *recvFlow) clearLocked() {
	f.pending = nil
	f.head = 0
	f.bytes = 0
}

// dropLocked snapshots the queue and discards it. This is the local-termination
// step: StreamEnded still reports what was never consumed, and the window
// counters stay where they are (state-invariants.md D-1).
func (f *recvFlow) dropLocked() {
	f.finalizeLocked()
	f.clearLocked()
}

// stampConsumedLocked restates the cumulative consumed count on frame when the
// peer advertised a limited window. A ping carries it so a lost credit frame is
// recovered without another round trip; an unlimited window never needs credit
// (protocol.md §8.3).
func (f *recvFlow) stampConsumedLocked(frame *frame) {
	if f.limit > 0 {
		setHeaderInt(frame.header, headerConsumed, f.dequeued)
	}
}

// finalizeLocked records the queue size before a termination path drops it. The
// first call wins, so the snapshot stays the state the caller actually saw. The
// caller must hold mu.
func (f *recvFlow) finalizeLocked() {
	if f.captured {
		return
	}
	f.captured = true
	f.finalMessages = f.queuedLocked()
	f.finalBytes = f.bytes
}

// queuedLocked reports how many messages are waiting to be delivered. The
// caller must hold mu.
func (f *recvFlow) queuedLocked() int {
	return len(f.pending) - f.head
}

// countLocked reports the queue size for StreamEnded: the snapshot a termination
// path took, or the live queue of a clean end. The caller must hold mu.
func (f *recvFlow) countLocked() (messages, bytes int) {
	if f.captured {
		return f.finalMessages, f.finalBytes
	}
	return f.queuedLocked(), f.bytes
}

// sendFlow is one stream's send direction: the peer's message window, the last
// committed sequence, the optional stall timer, and the time spent waiting for
// credit. It follows the same ownership rule as recvFlow: no lock of its own,
// every method assumes the owning stream's mu is held.
type sendFlow struct {
	sendWindow

	seq    int64
	stall  sendStall
	waited time.Duration
}

// newSendFlow builds the send direction with the window the peer advertised in
// ready.
func newSendFlow(limit int) sendFlow {
	return sendFlow{sendWindow: sendWindow{limit: limit}}
}

// nextSeqLocked returns the number the next outbound message must carry. It does
// not advance the sequence: the caller commits only after the publish succeeded,
// so a failed publish leaves the peer's expectation intact.
func (f *sendFlow) nextSeqLocked() int64 {
	return f.seq + 1
}

// commitLocked records a sequence that reached the wire and accounts for the
// message in the peer's window. The two belong together: both only become true
// after a successful publish.
func (f *sendFlow) commitLocked(next int64) {
	f.seq = next
	f.recordSent()
}

// setLimitLocked adopts the window a ready frame advertised.
func (f *sendFlow) setLimitLocked(limit int) {
	f.limit = limit
}

// waitCreditLocked blocks until the peer's window has room for one more message,
// accumulating the time spent waiting. With a positive timeout a window that
// stays full returns CodeResourceExhausted naming peer, and the timer is cleared
// so the next attempt starts fresh. The caller must hold mu, and mu is held
// again on return.
func (f *sendFlow) waitCreditLocked(mu *sync.Mutex, cond *sync.Cond, timeout time.Duration, peer string) error {
	start := time.Now()
	err := awaitCredit(mu, cond, &f.stall, timeout, peer)
	f.waited += time.Since(start)
	if err != nil {
		f.stall.resetLocked()
	}
	return err
}
