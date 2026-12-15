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
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestSendWindow(t *testing.T) {
	t.Parallel()
	window := sendWindow{limit: 2}
	if !window.canSend() {
		t.Fatal("empty window should allow a send")
	}
	window.recordSent()
	window.recordSent()
	if window.canSend() {
		t.Fatal("window of 2 should be full after two sends")
	}
	if advanced, err := window.recordConsumed(1); err != nil || !advanced {
		t.Fatalf("recordConsumed(1) = %v, %v; want progress", advanced, err)
	}
	if !window.canSend() {
		t.Fatal("one consumed message should free one slot")
	}
	if advanced, err := window.recordConsumed(1); err != nil || advanced {
		t.Fatalf("recordConsumed of a stale value = %v, %v; want no progress", advanced, err)
	}
	if advanced, err := window.recordConsumed(0); err != nil || advanced {
		t.Fatalf("recordConsumed(0) = %v, %v; want no progress", advanced, err)
	}
	window.recordSent()
	window.recordSent()
	if window.canSend() {
		t.Fatal("window should be full again")
	}
	if advanced, err := window.recordConsumed(3); err != nil || !advanced { // cumulative value, not a delta
		t.Fatalf("cumulative credit = %v, %v; want progress", advanced, err)
	}
	if !window.canSend() {
		t.Fatal("cumulative credit should free a slot")
	}

	unlimited := sendWindow{limit: 0}
	for i := 0; i < 100; i++ {
		if !unlimited.canSend() {
			t.Fatal("window 0 must be unlimited")
		}
		unlimited.recordSent()
	}
}

// TestSendWindowRejectsCreditBeyondSent pins the upper bound on
// Connect-Consumed: a peer may not acknowledge more messages than this side
// published. Without the bound one fabricated value makes sent-consumed hugely
// negative and disables the send window.
func TestSendWindowRejectsCreditBeyondSent(t *testing.T) {
	t.Parallel()
	window := sendWindow{limit: 2}
	window.recordSent()
	if advanced, err := window.recordConsumed(1); err != nil || !advanced {
		t.Fatalf("recordConsumed(1) = %v, %v; want progress", advanced, err)
	}
	advanced, err := window.recordConsumed(2)
	if err == nil || advanced {
		t.Fatalf("recordConsumed(2) after one send = %v, %v; want a DataLoss error", advanced, err)
	}
	requireCode(t, err, connect.CodeDataLoss)
	if window.consumed != 1 {
		t.Fatalf("rejected credit moved consumed to %d, want 1", window.consumed)
	}
	if !window.canSend() {
		t.Fatal("a rejected credit must not change the window")
	}
}

func TestRecvWindow(t *testing.T) {
	t.Parallel()
	window := recvWindow{limit: 4}
	for i := 0; i < 4; i++ {
		if err := window.accept(); err != nil {
			t.Fatalf("accept %d: %v", i, err)
		}
	}
	err := window.accept()
	requireCode(t, err, connect.CodeDataLoss)

	window.dequeue()
	if _, ok := window.creditDue(); ok {
		t.Fatal("one dequeue below the threshold must not trigger a credit frame")
	}
	if !window.outstandingCredit() {
		t.Fatal("credit below the threshold must ride on the next outbound frame")
	}
	if got, ok := window.creditDue(); ok || got != 0 {
		t.Fatalf("creditDue value = %d, %v; want 0, false", got, ok)
	}
	window.dequeue()
	credit, ok := window.creditDue()
	if !ok || credit != 2 {
		t.Fatalf("creditDue = %d, %v; want 2, true", credit, ok)
	}
	window.markCredited(credit)
	if _, ok := window.creditDue(); ok {
		t.Fatal("credit must not be re-sent before another dequeue")
	}

	unlimited := recvWindow{limit: 0}
	for i := 0; i < 100; i++ {
		if err := unlimited.accept(); err != nil {
			t.Fatalf("unlimited accept: %v", err)
		}
	}
	unlimited.dequeue()
	if _, ok := unlimited.creditDue(); ok {
		t.Fatal("an unlimited window must not send credit frames")
	}
	if unlimited.outstandingCredit() {
		t.Fatal("an unlimited window must not piggyback Connect-Consumed")
	}
}

func TestSeqGate(t *testing.T) {
	t.Parallel()
	gate := newSeqGate(1)
	for _, seq := range []int64{1, 2, 3} {
		if err := gate.check(seq); err != nil {
			t.Fatalf("check(%d): %v", seq, err)
		}
	}
	err := gate.check(5)
	requireCode(t, err, connect.CodeDataLoss)

	embedded := newSeqGate(2)
	if err := embedded.check(1); err == nil {
		t.Fatal("the message embedded in open occupies sequence 1, so msg must start at 2")
	}
	if err := embedded.check(2); err != nil {
		t.Fatalf("check(2): %v", err)
	}
}

// TestRecvFlowAdmitPopAndCredit pins the receive direction's bookkeeping as one
// unit: the queue, the byte total, the sequence gate, and the window move
// together, and a rejected frame leaves none of them behind.
func TestRecvFlowAdmitPopAndCredit(t *testing.T) {
	t.Parallel()
	flow := newRecvFlow(2, 0, 1)
	if err := flow.admitLocked(1, []byte("one"), false); err != nil {
		t.Fatalf("admit 1: %v", err)
	}
	if flow.queuedLocked() != 1 || flow.bytes != 3 {
		t.Fatalf("after admit: %d messages, %d bytes; want 1, 3", flow.queuedLocked(), flow.bytes)
	}
	gapErr := flow.admitLocked(3, []byte("gap"), false)
	if gapErr == nil {
		t.Fatal("a sequence gap must be rejected")
	}
	requireCode(t, gapErr, connect.CodeDataLoss)
	if flow.queuedLocked() != 1 || flow.bytes != 3 {
		t.Fatalf("the rejected gap changed the queue: %d messages, %d bytes; want 1, 3",
			flow.queuedLocked(), flow.bytes)
	}
	if err := flow.admitLocked(2, []byte("two"), false); err != nil {
		t.Fatalf("admit 2 after the rejected gap: %v", err)
	}
	message, credit, due := flow.popLocked()
	if string(message.raw) != "one" {
		t.Fatalf("pop = %q, want one", message.raw)
	}
	if !due || credit != 1 {
		t.Fatalf("first pop credit = %d, %v; want 1, true", credit, due)
	}
	if flow.bytes != 3 {
		t.Fatalf("bytes after the first pop = %d, want 3", flow.bytes)
	}
	if _, credit, due := flow.popLocked(); !due || credit != 2 {
		t.Fatalf("second pop credit = %d, %v; want 2, true", credit, due)
	}
	if flow.queuedLocked() != 0 || flow.bytes != 0 {
		t.Fatalf("queue after draining = %d messages, %d bytes; want 0, 0", flow.queuedLocked(), flow.bytes)
	}
}

// TestRecvFlowCompactsInsteadOfGrowing pins the other half of the queue reuse:
// a stream that keeps at least one message queued must reuse consumed slots
// instead of letting the array follow the number of frames received. Without
// compaction the slice would grow for the whole life of a busy stream even
// though its depth never exceeds one.
func TestRecvFlowCompactsInsteadOfGrowing(t *testing.T) {
	t.Parallel()
	flow := newRecvFlow(0, 0, 1)
	nextSeq := int64(1)
	queued := 0
	for i := 0; i < 128; i++ {
		payload := fmt.Sprintf("m%d", i)
		if err := flow.admitLocked(nextSeq, []byte(payload), false); err != nil {
			t.Fatalf("admit %d: %v", nextSeq, err)
		}
		nextSeq++
		queued++
		if queued < 2 {
			continue
		}
		message, _, _ := flow.popLocked()
		if want := fmt.Sprintf("m%d", i-1); string(message.raw) != want {
			t.Fatalf("pop at %d = %q, want %q", i, message.raw, want)
		}
		queued--
	}
	if slots := cap(flow.pending); slots > 4 {
		t.Fatalf("queue array grew to %d slots while depth stayed at one", slots)
	}
	message, _, _ := flow.popLocked()
	if want := "m127"; string(message.raw) != want {
		t.Fatalf("last pop = %q, want %q", message.raw, want)
	}
}

// TestRecvFlowDropsALargeQueueWhenItDrains pins both halves of the retention
// rule: an array sized by a one-off burst is released once the queue empties,
// while a small one keeps its slots so a stream that drains repeatedly does not
// reallocate on every message (ADR-075).
func TestRecvFlowDropsALargeQueueWhenItDrains(t *testing.T) {
	t.Parallel()
	flow := newRecvFlow(0, 0, 1)
	burst := maxRetainedQueueSlots + 1
	for i := 0; i < burst; i++ {
		if err := flow.admitLocked(int64(i+1), []byte{byte(i)}, false); err != nil {
			t.Fatalf("admit %d: %v", i+1, err)
		}
	}
	if slots := cap(flow.pending); slots <= maxRetainedQueueSlots {
		t.Fatalf("burst left %d slots, want more than %d for the case to be meaningful",
			slots, maxRetainedQueueSlots)
	}
	for i := 0; i < burst; i++ {
		flow.popLocked()
	}
	if got := cap(flow.pending); got > maxRetainedQueueSlots {
		t.Fatalf("drained queue kept %d slots, want at most %d", got, maxRetainedQueueSlots)
	}
	if flow.queuedLocked() != 0 || flow.bytes != 0 {
		t.Fatalf("queue after drain = %d messages, %d bytes; want 0, 0", flow.queuedLocked(), flow.bytes)
	}

	small := newRecvFlow(0, 0, 1)
	for i := 0; i < 8; i++ {
		if err := small.admitLocked(int64(i+1), []byte{byte(i)}, false); err != nil {
			t.Fatalf("small admit %d: %v", i+1, err)
		}
	}
	for i := 0; i < 8; i++ {
		small.popLocked()
	}
	if got := cap(small.pending); got < 8 {
		t.Fatalf("small drained queue kept %d slots, want its 8 slots reused", got)
	}
}

// TestRecvFlowStartSeqAfterEmbeddedMessage pins the open-frame case: when the
// first message rode on open it occupies sequence 1, so msg frames start at 2,
// and the compression flag survives the queue.
func TestRecvFlowStartSeqAfterEmbeddedMessage(t *testing.T) {
	t.Parallel()
	flow := newRecvFlow(2, 0, 2)
	if err := flow.admitLocked(1, []byte("embedded"), false); err == nil {
		t.Fatal("sequence 1 belongs to the message embedded in open")
	}
	if err := flow.admitLocked(2, []byte("next"), true); err != nil {
		t.Fatalf("admit 2: %v", err)
	}
	if flow.queuedLocked() != 1 || !flow.pending[flow.head].compressed {
		t.Fatalf("queued message = %d entries, compressed %v; want 1, true",
			flow.queuedLocked(), flow.pending[flow.head].compressed)
	}
}

// TestRecvFlowRejectsBeyondWindow pins that the advertised window is enforced
// before anything is queued. received still counts the offending frame: the call
// is about to terminate, so the divergence is what the peer caused, not state
// the stream keeps using.
func TestRecvFlowRejectsBeyondWindow(t *testing.T) {
	t.Parallel()
	flow := newRecvFlow(1, 0, 1)
	if err := flow.admitLocked(1, []byte("a"), false); err != nil {
		t.Fatalf("admit 1: %v", err)
	}
	err := flow.admitLocked(2, []byte("b"), false)
	requireCode(t, err, connect.CodeDataLoss)
	if flow.queuedLocked() != 1 || flow.bytes != 1 {
		t.Fatalf("after the rejected frame: %d messages, %d bytes; want 1, 1", flow.queuedLocked(), flow.bytes)
	}
	if flow.received != 2 {
		t.Fatalf("received = %d after the rejected frame, want 2", flow.received)
	}
}

// TestRecvFlowRejectsOverBudget pins the byte budget: the offending frame is not
// queued and does not move the byte total.
func TestRecvFlowRejectsOverBudget(t *testing.T) {
	t.Parallel()
	flow := newRecvFlow(0, 4, 1)
	if err := flow.admitLocked(1, []byte("abcd"), false); err != nil {
		t.Fatalf("admit 1: %v", err)
	}
	err := flow.admitLocked(2, []byte("e"), false)
	requireCode(t, err, connect.CodeResourceExhausted)
	if flow.queuedLocked() != 1 || flow.bytes != 4 {
		t.Fatalf("after the rejected frame: %d messages, %d bytes; want 1, 4", flow.queuedLocked(), flow.bytes)
	}
}

// TestRecvFlowClearKeepsWindow pins D-1: a locally terminated stream drops its
// queue without rolling the window counters back.
func TestRecvFlowClearKeepsWindow(t *testing.T) {
	t.Parallel()
	flow := newRecvFlow(4, 0, 1)
	if err := flow.admitLocked(1, []byte("a"), false); err != nil {
		t.Fatalf("admit 1: %v", err)
	}
	if err := flow.admitLocked(2, []byte("bb"), false); err != nil {
		t.Fatalf("admit 2: %v", err)
	}
	message, _, _ := flow.popLocked()
	if string(message.raw) != "a" {
		t.Fatalf("pop = %q, want a", message.raw)
	}
	received, dequeued := flow.received, flow.dequeued
	flow.clearLocked()
	if flow.queuedLocked() != 0 || flow.bytes != 0 {
		t.Fatalf("queue after clear = %d messages, %d bytes; want 0, 0", flow.queuedLocked(), flow.bytes)
	}
	if flow.received != received || flow.dequeued != dequeued {
		t.Fatalf("clear rolled the window back: received %d->%d, dequeued %d->%d",
			received, flow.received, dequeued, flow.dequeued)
	}
}

// TestRecvFlowSnapshotSurvivesClear pins the StreamEnded accounting: the first
// snapshot wins and keeps reporting the queue the stream dropped.
func TestRecvFlowSnapshotSurvivesClear(t *testing.T) {
	t.Parallel()
	flow := newRecvFlow(0, 0, 1)
	if err := flow.admitLocked(1, []byte("ab"), false); err != nil {
		t.Fatalf("admit 1: %v", err)
	}
	if err := flow.admitLocked(2, []byte("cde"), false); err != nil {
		t.Fatalf("admit 2: %v", err)
	}
	if messages, bytes := flow.countLocked(); messages != 2 || bytes != 5 {
		t.Fatalf("live count = %d messages, %d bytes; want 2, 5", messages, bytes)
	}
	flow.finalizeLocked()
	flow.clearLocked()
	if messages, bytes := flow.countLocked(); messages != 2 || bytes != 5 {
		t.Fatalf("count after clear = %d messages, %d bytes; want 2, 5", messages, bytes)
	}
	if err := flow.admitLocked(3, []byte("fg"), false); err != nil {
		t.Fatalf("admit 3: %v", err)
	}
	flow.finalizeLocked()
	if messages, _ := flow.countLocked(); messages != 2 {
		t.Fatalf("messages after the second snapshot = %d, want 2", messages)
	}
}

// TestRecvFlowStampsConsumed pins the ping restatement: a limited window carries
// the cumulative consumed count, an unlimited one carries nothing.
func TestRecvFlowStampsConsumed(t *testing.T) {
	t.Parallel()
	limited := newRecvFlow(2, 0, 1)
	if err := limited.admitLocked(1, []byte("a"), false); err != nil {
		t.Fatalf("admit: %v", err)
	}
	limited.popLocked()
	frame := newFrame(framePing)
	limited.stampConsumedLocked(frame)
	if got := frame.header[headerConsumed]; len(got) != 1 || got[0] != "1" {
		t.Fatalf("%s on the ping = %v, want [1]", headerConsumed, got)
	}

	unlimited := newRecvFlow(0, 0, 1)
	frame = newFrame(framePing)
	unlimited.stampConsumedLocked(frame)
	if got := frame.header[headerConsumed]; len(got) != 0 {
		t.Fatalf("an unlimited window must not stamp %s, got %v", headerConsumed, got)
	}
}

// TestSendFlowCommitsAfterPublish pins the sequence rule: nextSeqLocked does not
// advance anything, commitLocked records both the sequence and the window slot,
// and the window still bounds the sender.
func TestSendFlowCommitsAfterPublish(t *testing.T) {
	t.Parallel()
	flow := newSendFlow(2)
	next := flow.nextSeqLocked()
	if next != 1 {
		t.Fatalf("first sequence = %d, want 1", next)
	}
	if flow.seq != 0 || flow.sent != 0 {
		t.Fatalf("nextSeqLocked advanced state: seq %d, sent %d; want 0, 0", flow.seq, flow.sent)
	}
	flow.commitLocked(next)
	if flow.seq != 1 || flow.sent != 1 {
		t.Fatalf("after commit: seq %d, sent %d; want 1, 1", flow.seq, flow.sent)
	}
	flow.commitLocked(flow.nextSeqLocked())
	if flow.canSend() {
		t.Fatal("a window of two must be full after two commits")
	}
	flow.setLimitLocked(3)
	if !flow.canSend() {
		t.Fatal("a wider advertised window must admit another send")
	}
	if advanced, err := flow.recordConsumed(1); err != nil || !advanced {
		t.Fatalf("recordConsumed(1) = %v, %v; want progress", advanced, err)
	}
}

// TestSendFlowAccumulatesWait pins that the time spent blocked for credit is
// recorded on the send direction, which is what StreamMetrics reports.
func TestSendFlowAccumulatesWait(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	cond := sync.NewCond(&mu)
	flow := newSendFlow(1)
	mu.Lock()
	go func() {
		time.Sleep(10 * time.Millisecond)
		mu.Lock()
		cond.Broadcast()
		mu.Unlock()
	}()
	err := flow.waitCreditLocked(&mu, cond, 0, "peer")
	mu.Unlock()
	if err != nil {
		t.Fatalf("waitCredit: %v", err)
	}
	if flow.waited <= 0 {
		t.Fatal("the wait must be recorded for StreamMetrics")
	}
}

// openClientStream opens a client stream and returns its concrete state once
// ready has arrived. Tests that assert on the handshake need the stream to be
// past open before they can attribute a blocked Send to flow control.
func openClientStream(t *testing.T, transport *Transport, spec connect.Spec) connect.ClientStream {
	t.Helper()
	client := connect.NewClient(transport)
	stream, err := client.CallClientStream(context.Background(), spec)
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	if err := stream.SendHeaders(); err != nil {
		t.Fatalf("SendHeaders: %v", err)
	}
	state, ok := stream.(*clientStream)
	if !ok {
		t.Fatalf("client stream type = %T, want *clientStream", stream)
	}
	eventually(t, 5*time.Second, "client ready", func() bool {
		state.mu.Lock()
		defer state.mu.Unlock()
		return state.ready
	})
	return stream
}

// TestFlowControlBlocksSendUntilCredit is M6-T1: with a peer window of one
// message, the second request stays blocked until the handler consumes the
// first, and the credit that consumption produces releases it.
func TestFlowControlBlocksSendUntilCredit(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	gate := make(chan struct{})
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			<-gate
			for {
				var req wrapperspb.StringValue
				err := stream.Receive(&req)
				if errors.Is(err, io.EOF) {
					return nil
				}
				if err != nil {
					return err
				}
				if err := stream.Send(&wrapperspb.StringValue{Value: "echo:" + req.Value}); err != nil {
					return err
				}
			}
		},
	})
	// The server advertises one unread request; the client may therefore have
	// only one request message un-consumed at a time.
	service, err := Mount(conn, server, WithWindow(1))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	stream := openClientStream(t, transport, bidiSpec())
	// The first Send embeds its message in open, so it counts as sent but does
	// not wait for the handshake.
	if err := stream.Send(&wrapperspb.StringValue{Value: "one"}); err != nil {
		t.Fatalf("first Send: %v", err)
	}

	second := make(chan error, 1)
	go func() { second <- stream.Send(&wrapperspb.StringValue{Value: "two"}) }()
	select {
	case err := <-second:
		t.Fatalf("second Send = %v before the handler consumed the first message", err)
	case <-time.After(100 * time.Millisecond):
		// Still waiting for credit: exactly the window of one.
	}
	close(gate)

	select {
	case err := <-second:
		if err != nil {
			t.Fatalf("second Send after credit: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second Send did not resume after the handler consumed the first message")
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	for _, want := range []string{"echo:one", "echo:two"} {
		var got wrapperspb.StringValue
		if err := stream.Receive(&got); err != nil {
			t.Fatalf("Receive %q: %v", want, err)
		}
		if got.Value != want {
			t.Fatalf("Receive = %q, want %q", got.Value, want)
		}
	}
	var extra wrapperspb.StringValue
	if err := stream.Receive(&extra); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive after end = %v, want io.EOF", err)
	}
}

// TestFlowControlPiggybacksCredit is M6-T2's batching rule: below the
// half-window threshold no stand-alone credit frame is sent, so the consumed
// count must ride on the next response message instead.
func TestFlowControlPiggybacksCredit(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "ok"})
		},
	})
	// A window of eight makes the credit threshold four, so one consumed
	// request is below it.
	service, err := Mount(conn, server, WithWindow(8))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testBidiProcedure, "bidi")
	call.open(nil, nil)
	call.expect(frameReady)
	call.send(&wrapperspb.StringValue{Value: "req"})

	frame := call.expect(frameMsg)
	if got := headerValue(frame, headerConsumed); got != "1" {
		t.Fatalf("%s on the response message = %q, want 1", headerConsumed, got)
	}
	if endErr, _ := call.expectEnd(); endErr != nil {
		t.Fatalf("end = %v, want a clean end", endErr)
	}
}

// TestFlowControlSendsStandaloneCredit is the other half of M6-T2: reaching
// the threshold publishes a credit frame immediately.
func TestFlowControlSendsStandaloneCredit(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			// Keep the call open so no response frame can piggyback the credit.
			<-ctx.Done()
			return ctx.Err()
		},
	})
	// A window of two sets the threshold to one: the first dequeue is enough.
	service, err := Mount(conn, server, WithWindow(2))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testBidiProcedure, "bidi")
	call.open(nil, nil)
	call.expect(frameReady)
	call.send(&wrapperspb.StringValue{Value: "req"})

	credit := call.expect(frameCredit)
	if got := headerValue(credit, headerConsumed); got != "1" {
		t.Fatalf("%s on the credit frame = %q, want 1", headerConsumed, got)
	}
}

// TestFlowControlPeerExceedsWindow is M6-T3 on the server: a peer that keeps
// publishing past the advertised window is detected as DataLoss, the handler is
// released, and the error reaches the peer in the end frame.
func TestFlowControlPeerExceedsWindow(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	handlerErr := make(chan error, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			// Never read while the violation is in flight: reading would
			// dequeue a message and make room in the window.
			<-ctx.Done()
			var req wrapperspb.StringValue
			err := stream.Receive(&req)
			handlerErr <- err
			return err
		},
	})
	service, err := Mount(conn, server, WithWindow(1))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testBidiProcedure, "bidi")
	call.open(nil, nil)
	call.expect(frameReady)
	// Both messages arrive with nothing dequeued, so the second is past the
	// advertised window of one.
	call.send(&wrapperspb.StringValue{Value: "one"})
	call.send(&wrapperspb.StringValue{Value: "two"})

	select {
	case err := <-handlerErr:
		natstest.RequireCode(t, err, connect.CodeDataLoss)
	case <-time.After(5 * time.Second):
		t.Fatal("handler was not released after the window violation")
	}
	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeDataLoss)
}

// TestFlowControlClientRejectsExcessMessages is M6-T3 on the client: a server
// that ignores the advertised window aborts the call locally with DataLoss.
func TestFlowControlClientRejectsExcessMessages(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	subject, err := subjectForProcedure(testSubjectPrefix, testBidiProcedure)
	if err != nil {
		t.Fatalf("subjectForProcedure: %v", err)
	}
	opens := make(chan *nats.Msg, 1)
	openSub, err := conn.ChanSubscribe(subject, opens)
	if err != nil {
		t.Fatalf("subscribe procedure subject: %v", err)
	}
	t.Cleanup(func() { _ = openSub.Unsubscribe() })
	if err := conn.Flush(); err != nil {
		t.Fatalf("flush subscription: %v", err)
	}
	payload := marshalString(t, &wrapperspb.StringValue{Value: "x"})
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		var open *nats.Msg
		select {
		case open = <-opens:
		case <-done:
			return
		}
		publishRawFrame(t, conn, open.Reply, &frame{kind: frameReady, header: nats.Header(readyFrameHeaders(1))}, nil)
		// Three messages against a window of one: the second already exceeds
		// what the client said it could buffer.
		for seq := int64(1); seq <= 3; seq++ {
			msg := newFrame(frameMsg)
			setHeaderInt(msg.header, headerSeq, seq)
			publishRawFrame(t, conn, open.Reply, msg, payload)
		}
	}()

	transport, err := NewTransport(conn, WithWindow(1))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	client := connect.NewClient(transport)
	stream, err := client.CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	// The fake server only answers once open is on the wire.
	if err := stream.SendHeaders(); err != nil {
		t.Fatalf("SendHeaders: %v", err)
	}
	state, ok := stream.(*clientStream)
	if !ok {
		t.Fatalf("client stream type = %T, want *clientStream", stream)
	}
	eventually(t, 5*time.Second, "the client to abort the over-window call", func() bool {
		state.mu.Lock()
		defer state.mu.Unlock()
		return state.terminal
	})
	state.mu.Lock()
	terminalErr := state.terminalErr
	state.mu.Unlock()
	natstest.RequireCode(t, terminalErr, connect.CodeDataLoss)
}

// TestFlowControlClientRejectsCreditBeyondSent is the client half of the credit
// bound: a server that acknowledges a request the client never sent must abort
// the call with DataLoss instead of widening the client's send window.
func TestFlowControlClientRejectsCreditBeyondSent(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	subject, err := subjectForProcedure(testSubjectPrefix, testBidiProcedure)
	if err != nil {
		t.Fatalf("subjectForProcedure: %v", err)
	}
	opens := make(chan *nats.Msg, 1)
	openSub, err := conn.ChanSubscribe(subject, opens)
	if err != nil {
		t.Fatalf("subscribe procedure subject: %v", err)
	}
	t.Cleanup(func() { _ = openSub.Unsubscribe() })
	if err := conn.Flush(); err != nil {
		t.Fatalf("flush subscription: %v", err)
	}
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		var open *nats.Msg
		select {
		case open = <-opens:
		case <-done:
			return
		}
		publishRawFrame(t, conn, open.Reply, &frame{kind: frameReady, header: nats.Header(readyFrameHeaders(1))}, nil)
		// The client opened without a message, so it has published nothing in
		// this direction; acknowledging one message is a flow-control violation.
		credit := newFrame(frameCredit)
		setHeaderInt(credit.header, headerConsumed, 1)
		publishRawFrame(t, conn, open.Reply, credit, nil)
	}()

	transport, err := NewTransport(conn, WithWindow(1))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	client := connect.NewClient(transport)
	stream, err := client.CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	if err := stream.SendHeaders(); err != nil {
		t.Fatalf("SendHeaders: %v", err)
	}
	state, ok := stream.(*clientStream)
	if !ok {
		t.Fatalf("client stream type = %T, want *clientStream", stream)
	}
	eventually(t, 5*time.Second, "the client to abort the over-credited call", func() bool {
		state.mu.Lock()
		defer state.mu.Unlock()
		return state.terminal
	})
	state.mu.Lock()
	terminalErr := state.terminalErr
	state.mu.Unlock()
	natstest.RequireCode(t, terminalErr, connect.CodeDataLoss)
}

// TestFlowControlSlowConsumerKeepsAllMessages is M6-T10: a slow reader plus a
// full sender must lose nothing. The small window forces the server to wait for
// credit, so the NATS channel never overflows even though Receive is slow.
func TestFlowControlSlowConsumerKeepsAllMessages(t *testing.T) {
	t.Parallel()
	const count = 100
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.Int32Value
			if err := stream.Receive(&req); err != nil {
				return err
			}
			for i := int32(1); i <= count; i++ {
				if err := stream.Send(&wrapperspb.Int32Value{Value: i}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	transport := startService(t, server, WithWindow(2))
	client := connect.NewClient(transport)
	stream, err := client.CallServerStream(
		context.Background(),
		serverStreamSpec(),
		&wrapperspb.Int32Value{Value: count},
	)
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })

	for want := int32(1); want <= count; want++ {
		var got wrapperspb.Int32Value
		if err := stream.Receive(&got); err != nil {
			t.Fatalf("Receive %d: %v", want, err)
		}
		if got.Value != want {
			t.Fatalf("Receive %d = %d, want %d", want, got.Value, want)
		}
		// A deliberately slow consumer: with a window of two, the sender has
		// to wait rather than race ahead of the subscription channel.
		time.Sleep(2 * time.Millisecond)
	}
	var extra wrapperspb.Int32Value
	if err := stream.Receive(&extra); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive after end = %v, want io.EOF", err)
	}
}

// TestFlowControlDetectsDroppedFrames is M6-T4: when a stream's response queue
// overflows, the reader must turn the lost frames into DataLoss. The test holds
// the stream lock so the reader cannot drain the one-slot queue while the
// handler floods it, which makes the overflow deterministic.
func TestFlowControlDetectsDroppedFrames(t *testing.T) {
	t.Parallel()
	const burst = 100
	conn, _ := natstest.RunServer(t)
	start := make(chan struct{})
	sent := make(chan struct{})
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			<-start
			for i := 0; i < burst; i++ {
				if err := stream.Send(&wrapperspb.StringValue{Value: fmt.Sprint(i)}); err != nil {
					return err
				}
			}
			close(sent)
			return nil
		},
	})
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	// An unlimited window disables the subscription's flow-control capacity,
	// so the one-slot read buffer is what the burst overflows.
	transport, err := NewTransport(conn, WithWindow(0), WithStreamMaxBytes(64<<20), WithReadBuffer(1))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	stream := openClientStream(t, transport, bidiSpec())
	state, ok := stream.(*clientStream)
	if !ok {
		t.Fatalf("stream is %T, want *clientStream", stream)
	}

	state.mu.Lock()
	close(start)
	select {
	case <-sent:
	case <-time.After(5 * time.Second):
		state.mu.Unlock()
		t.Fatal("handler did not finish the burst")
	}
	eventually(t, 5*time.Second, "the response queue to overflow", func() bool {
		select {
		case <-state.queue.overflow:
			return true
		default:
			return false
		}
	})
	state.mu.Unlock()

	eventually(t, 5*time.Second, "the client to report the dropped frames", func() bool {
		state.mu.Lock()
		defer state.mu.Unlock()
		return state.terminal
	})
	state.mu.Lock()
	terminalErr := state.terminalErr
	state.mu.Unlock()
	natstest.RequireCode(t, terminalErr, connect.CodeDataLoss)
}

// eventually polls condition until it is true or the timeout passes.
func eventually(t *testing.T, timeout time.Duration, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, what)
}

// readyFrameHeaders builds the header set of a valid ready frame for hand-built
// servers.
func readyFrameHeaders(window int) map[string][]string {
	headers := map[string][]string{}
	setHeader(headers, headerFrame, frameReady.String())
	setHeaderInt(headers, headerProtocolVersion, protocolVersion)
	setHeader(headers, headerCodec, "proto")
	setHeader(headers, headerContentEncoding, encodingIdentity)
	setHeaderInt(headers, headerWindow, int64(window))
	// Frame form: ready carries the server-owned request inbox. A fake server
	// that wants the client's follow-up frames must override this subject with
	// one it subscribes to.
	setHeader(headers, headerRequestSubject, nats.NewInbox()+".srv.req")
	return headers
}

// publishRawFrame publishes one hand-built frame. It is for fake servers that
// need a shape the real transport never produces.
func publishRawFrame(t *testing.T, conn *nats.Conn, subject string, f *frame, payload []byte) {
	t.Helper()
	if err := conn.PublishMsg(&nats.Msg{
		Subject: subject,
		Header:  nats.Header(f.header),
		Data:    payload,
	}); err != nil {
		t.Errorf("publish %s frame: %v", f.kind, err)
	}
}
