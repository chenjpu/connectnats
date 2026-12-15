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
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// The stream state machines in client_stream.go and server_stream.go keep
// several booleans, counters, and queue fields under one mutex each. Behavioral
// tests show that a given sequence works; they cannot show that an impossible
// combination never appears. These checks pin the relations that hold in every
// reachable state, so a future edit that reorders two writes or forgets to
// clear a counter fails here instead of only in the one interleaving a
// behavioral test happens to exercise.
//
// Two relations are deliberately not asserted, because the implementation
// deviates on purpose and docs/state-invariants.md lists both:
//
//   - After a local termination (Close, abort, context end) the client drops
//     pending messages without rolling the receive window back, so
//     received-dequeued no longer equals len(pending). The stream is dead and
//     the window is never advertised again.
//   - A server end frame published by timeout, shutdown, or idle expiry does
//     not flush buffered response headers first: the call fails without a
//     message, so the client never reads them.

// clientState is a consistent sample of the client state machine.
type clientState struct {
	closed         bool
	terminal       bool
	peerEnded      bool
	cancelSent     bool
	opened         bool
	ready          bool
	sendClosed     bool
	metaSealed     bool
	armed          bool
	cleanupPending bool
	metaBytes      int
	headerMax      int
	pending        int
	pendingBytes   int
	sumRaw         int
	received       int64
	dequeued       int64
	lastCredited   int64
}

func sampleClient(s *clientStream) clientState {
	s.mu.Lock()
	defer s.mu.Unlock()
	sum := 0
	for _, message := range s.recv.pending[s.recv.head:] {
		sum += len(message.raw)
	}
	return clientState{
		closed:         s.closed,
		terminal:       s.terminal,
		peerEnded:      s.peerEnded,
		cancelSent:     s.cancelSent,
		opened:         s.opened,
		ready:          s.ready,
		sendClosed:     s.sendClosed,
		metaSealed:     s.responseMetaSealed,
		armed:          s.armed,
		cleanupPending: s.cleanupPending,
		metaBytes:      s.responseMetaBytes,
		headerMax:      s.opts.headerMaxBytes,
		pending:        s.recv.queuedLocked(),
		pendingBytes:   s.recv.bytes,
		sumRaw:         sum,
		received:       s.recv.received,
		dequeued:       s.recv.dequeued,
		lastCredited:   s.recv.lastCredited,
	}
}

// checkClientInvariants reports every broken client relation. t.Errorf (not
// Fatalf) keeps it usable from goroutines other than the test's own.
func checkClientInvariants(t *testing.T, s *clientStream, where string) {
	t.Helper()
	state := sampleClient(s)
	if state.closed && !state.terminal {
		t.Errorf("%s: closed without terminal", where)
	}
	if state.peerEnded && !state.terminal {
		t.Errorf("%s: peerEnded without terminal", where)
	}
	if state.cancelSent {
		// A cancel is only meaningful on a stream the peer is still waiting
		// for: opened, ready, and not already ended by the peer.
		if !state.terminal || !state.opened || !state.ready || state.peerEnded {
			t.Errorf("%s: cancelSent with terminal=%t opened=%t ready=%t peerEnded=%t",
				where, state.terminal, state.opened, state.ready, state.peerEnded)
		}
	}
	if state.terminal && !state.peerEnded && (state.pending != 0 || state.pendingBytes != 0) {
		t.Errorf("%s: local termination kept %d pending message(s), %d byte(s)",
			where, state.pending, state.pendingBytes)
	}
	if state.pendingBytes != state.sumRaw {
		t.Errorf("%s: pendingBytes = %d, sum of queued payloads = %d",
			where, state.pendingBytes, state.sumRaw)
	}
	// A peer end keeps the queue for Receive to drain, so the window and the
	// queue stay in step until a local termination drops it.
	if (!state.terminal || state.peerEnded) && state.received-state.dequeued != int64(state.pending) {
		t.Errorf("%s: received-dequeued = %d, queued = %d",
			where, state.received-state.dequeued, state.pending)
	}
	if state.lastCredited > state.dequeued {
		t.Errorf("%s: lastCredited = %d exceeds dequeued = %d", where, state.lastCredited, state.dequeued)
	}
	if state.dequeued > state.received {
		t.Errorf("%s: dequeued = %d exceeds received = %d", where, state.dequeued, state.received)
	}
	if state.metaSealed && !state.ready {
		t.Errorf("%s: response metadata sealed before ready", where)
	}
	if state.headerMax > 0 && state.metaBytes > state.headerMax {
		t.Errorf("%s: response metadata %d exceeds the %d byte budget", where, state.metaBytes, state.headerMax)
	}
	if state.cleanupPending && state.armed {
		t.Errorf("%s: cleanup still pending after arm", where)
	}
	if state.sendClosed && !state.opened && !state.terminal {
		t.Errorf("%s: sendClosed with opened=false terminal=false", where)
	}
}

// serverState is a consistent sample of the server state machine.
type serverState struct {
	pending         int
	pendingBytes    int
	sumRaw          int
	received        int64
	dequeued        int64
	lastCredited    int64
	aborted         bool
	terminating     bool
	endSent         bool
	rxEOF           bool
	cardinalityDone bool
	singleRequest   bool
	window          int
	sent            int64
	consumed        int64
}

func sampleServer(s *serverStream) serverState {
	s.mu.Lock()
	defer s.mu.Unlock()
	sum := 0
	for _, message := range s.recv.pending[s.recv.head:] {
		sum += len(message.raw)
	}
	return serverState{
		pending:         s.recv.queuedLocked(),
		pendingBytes:    s.recv.bytes,
		sumRaw:          sum,
		received:        s.recv.received,
		dequeued:        s.recv.dequeued,
		lastCredited:    s.recv.lastCredited,
		aborted:         s.aborted,
		terminating:     s.terminating != nil,
		endSent:         s.endSent,
		rxEOF:           s.rxEOF,
		cardinalityDone: s.rxCardinalityDone,
		singleRequest:   s.singleRequest,
		window:          s.send.limit,
		sent:            s.send.sent,
		consumed:        s.send.consumed,
	}
}

// checkServerInvariants reports every broken server relation.
func checkServerInvariants(t *testing.T, s *serverStream, where string) {
	t.Helper()
	state := sampleServer(s)
	if state.received-state.dequeued != int64(state.pending) {
		t.Errorf("%s: received-dequeued = %d, queued = %d",
			where, state.received-state.dequeued, state.pending)
	}
	if state.pendingBytes != state.sumRaw {
		t.Errorf("%s: pendingBytes = %d, sum of queued payloads = %d",
			where, state.pendingBytes, state.sumRaw)
	}
	if state.lastCredited > state.dequeued {
		t.Errorf("%s: lastCredited = %d exceeds dequeued = %d", where, state.lastCredited, state.dequeued)
	}
	if state.dequeued > state.received {
		t.Errorf("%s: dequeued = %d exceeds received = %d", where, state.dequeued, state.received)
	}
	if state.aborted && !state.terminating {
		t.Errorf("%s: aborted without a terminal reason", where)
	}
	if state.cardinalityDone && !state.singleRequest {
		t.Errorf("%s: cardinality completed on a streaming request", where)
	}
	if state.window > 0 && state.sent-state.consumed > int64(state.window) {
		t.Errorf("%s: in flight %d exceeds the %d message window",
			where, state.sent-state.consumed, state.window)
	}
}

// newInvariantClientStream builds a client stream on its own connection so a
// test controls the context and the response frames.
func newInvariantClientStream(ctx context.Context, t *testing.T, opts ...Option) (*clientStream, *nats.Conn, context.CancelFunc) {
	t.Helper()
	conn, _ := natstest.RunServer(t)
	transport, err := NewTransport(conn, opts...)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	ownCtx, cancel := context.WithCancel(ctx)
	raw, err := transport.NewClientStream(ownCtx, bidiSpec())
	if err != nil {
		cancel()
		t.Fatalf("NewClientStream: %v", err)
	}
	stream, ok := raw.(*clientStream)
	if !ok {
		cancel()
		t.Fatalf("stream type = %T, want *clientStream", raw)
	}
	t.Cleanup(func() {
		_ = stream.Close()
		cancel()
	})
	return stream, conn, cancel
}

// absorbOpen publishes the open frame for a stream whose procedure has no
// server. A real subscription swallows it, otherwise NATS answers the reply
// subject with the 503 no-responders status and the client aborts before ready.
func absorbOpen(t *testing.T, conn *nats.Conn, s *clientStream) {
	t.Helper()
	subject, err := subjectForProcedure(testSubjectPrefix, s.spec.Procedure)
	if err != nil {
		t.Fatalf("subjectForProcedure: %v", err)
	}
	sub, err := conn.SubscribeSync(subject)
	if err != nil {
		t.Fatalf("subscribe %s: %v", subject, err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	if err := conn.Flush(); err != nil {
		t.Fatalf("flush subscription: %v", err)
	}
	if err := s.ensureOpen(); err != nil {
		t.Fatalf("ensureOpen: %v", err)
	}
}

// TestClientInvariantsAcrossTerminationPaths drives every client termination
// entry and checks the relations after each one. The expectations double as
// documentation of which entry claims which state.
func TestClientInvariantsAcrossTerminationPaths(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		drive  func(t *testing.T, s *clientStream, conn *nats.Conn, cancel context.CancelFunc)
		expect func(t *testing.T, got clientState)
	}{
		{
			name: "server end before ready",
			drive: func(t *testing.T, s *clientStream, conn *nats.Conn, _ context.CancelFunc) {
				t.Helper()
				publishMatrixFrame(t, conn, s.respInbox, frameEnd, nil, nil)
			},
			expect: func(t *testing.T, got clientState) {
				t.Helper()
				if !got.terminal || !got.peerEnded {
					t.Errorf("terminal=%t peerEnded=%t, want both", got.terminal, got.peerEnded)
				}
			},
		},
		{
			name: "server end after ready keeps queued messages",
			drive: func(t *testing.T, s *clientStream, conn *nats.Conn, _ context.CancelFunc) {
				t.Helper()
				publishMatrixReady(t, conn, s.respInbox)
				publishMatrixFrame(t, conn, s.respInbox, frameMsg, func(headers map[string][]string) {
					setHeaderInt(headers, headerSeq, 1)
				}, marshalString(t, &wrapperspb.StringValue{Value: "queued"}))
				publishMatrixFrame(t, conn, s.respInbox, frameEnd, nil, nil)
			},
			expect: func(t *testing.T, got clientState) {
				t.Helper()
				if !got.terminal || !got.peerEnded {
					t.Errorf("terminal=%t peerEnded=%t, want both", got.terminal, got.peerEnded)
				}
				if got.pending != 1 {
					t.Errorf("pending = %d, want the undelivered message kept for Receive", got.pending)
				}
				if !got.metaSealed {
					t.Errorf("metaSealed = false after the first message")
				}
			},
		},
		{
			name: "local close before ready",
			drive: func(t *testing.T, s *clientStream, _ *nats.Conn, _ context.CancelFunc) {
				t.Helper()
				if err := s.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			},
			expect: func(t *testing.T, got clientState) {
				t.Helper()
				if !got.terminal || got.peerEnded || got.pending != 0 {
					t.Errorf("terminal=%t peerEnded=%t pending=%d, want a local termination with no queue",
						got.terminal, got.peerEnded, got.pending)
				}
				if got.cancelSent {
					t.Errorf("cancelSent before ready = true, want false")
				}
			},
		},
		{
			name: "local close after ready cancels and drops the queue",
			drive: func(t *testing.T, s *clientStream, conn *nats.Conn, _ context.CancelFunc) {
				t.Helper()
				absorbOpen(t, conn, s)
				publishMatrixReady(t, conn, s.respInbox)
				eventually(t, 5*time.Second, "ready", func() bool {
					return sampleClient(s).ready
				})
				publishMatrixFrame(t, conn, s.respInbox, frameMsg, func(headers map[string][]string) {
					setHeaderInt(headers, headerSeq, 1)
				}, marshalString(t, &wrapperspb.StringValue{Value: "dropped"}))
				eventually(t, 5*time.Second, "the message to be queued", func() bool {
					return sampleClient(s).pending == 1
				})
				if err := s.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			},
			expect: func(t *testing.T, got clientState) {
				t.Helper()
				if !got.terminal || got.peerEnded {
					t.Errorf("terminal=%t peerEnded=%t, want a local termination", got.terminal, got.peerEnded)
				}
				if got.pending != 0 {
					t.Errorf("pending = %d, want the local termination to drop the queue", got.pending)
				}
				if !got.cancelSent {
					t.Errorf("cancelSent = false, want a cancel for an opened, ready stream")
				}
			},
		},
		{
			name: "context cancellation after ready cancels",
			drive: func(t *testing.T, s *clientStream, conn *nats.Conn, cancel context.CancelFunc) {
				t.Helper()
				absorbOpen(t, conn, s)
				publishMatrixReady(t, conn, s.respInbox)
				eventually(t, 5*time.Second, "ready", func() bool {
					return sampleClient(s).ready
				})
				cancel()
			},
			expect: func(t *testing.T, got clientState) {
				t.Helper()
				if !got.terminal || got.peerEnded {
					t.Errorf("terminal=%t peerEnded=%t, want a local termination", got.terminal, got.peerEnded)
				}
				if !got.cancelSent {
					t.Errorf("cancelSent = false, want the cancel for a ready stream")
				}
			},
		},
		{
			name: "protocol error before ready",
			drive: func(t *testing.T, s *clientStream, conn *nats.Conn, _ context.CancelFunc) {
				t.Helper()
				publishMatrixFrame(t, conn, s.respInbox, frameMsg, func(headers map[string][]string) {
					setHeaderInt(headers, headerSeq, 1)
				}, marshalString(t, &wrapperspb.StringValue{Value: "early"}))
			},
			expect: func(t *testing.T, got clientState) {
				t.Helper()
				if !got.terminal || got.peerEnded {
					t.Errorf("terminal=%t peerEnded=%t, want a local protocol termination",
						got.terminal, got.peerEnded)
				}
			},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			stream, conn, cancel := newInvariantClientStream(context.Background(), t)
			checkClientInvariants(t, stream, "before driving")
			testCase.drive(t, stream, conn, cancel)
			eventually(t, 5*time.Second, "the stream to reach a terminal state", func() bool {
				return sampleClient(stream).terminal
			})
			checkClientInvariants(t, stream, "after termination")
			testCase.expect(t, sampleClient(stream))
			// Cleanup must leave the armed flag consistent with the pending bit.
			_ = stream.Close()
			eventually(t, 5*time.Second, "cleanup to arm", func() bool {
				return sampleClient(stream).armed
			})
			checkClientInvariants(t, stream, "after cleanup")
		})
	}
}

// TestClientInvariantsUnderConcurrentTermination races the four ways a client
// call can end: Close, context cancellation, a server end, and a protocol
// error. Whatever the winner, the invariants hold and StreamEnded fires once.
func TestClientInvariantsUnderConcurrentTermination(t *testing.T) {
	t.Parallel()
	const iterations = 24
	for iteration := 0; iteration < iterations; iteration++ {
		var ended atomic.Int32
		stream, conn, cancel := newInvariantClientStream(context.Background(), t, WithMetrics(Metrics{
			StreamEnded: func(StreamMetrics, *connect.Error) { ended.Add(1) },
		}))
		absorbOpen(t, conn, stream)
		publishMatrixReady(t, conn, stream.respInbox)
		eventually(t, 5*time.Second, "ready", func() bool {
			return sampleClient(stream).ready
		})

		var group sync.WaitGroup
		group.Add(4)
		go func() {
			defer group.Done()
			_ = stream.Close()
		}()
		go func() {
			defer group.Done()
			cancel()
		}()
		go func() {
			defer group.Done()
			publishMatrixFrame(t, conn, stream.respInbox, frameEnd, nil, nil)
		}()
		go func() {
			defer group.Done()
			// A gap in Connect-Seq terminates through abort, not handleEnd.
			publishMatrixFrame(t, conn, stream.respInbox, frameMsg, func(headers map[string][]string) {
				setHeaderInt(headers, headerSeq, 7)
			}, marshalString(t, &wrapperspb.StringValue{Value: "out of order"}))
		}()
		group.Wait()

		eventually(t, 5*time.Second, "the terminal state", func() bool {
			return sampleClient(stream).terminal
		})
		eventually(t, 5*time.Second, "exactly one StreamEnded callback", func() bool {
			return ended.Load() == 1
		})
		checkClientInvariants(t, stream, "after a concurrent termination")
		cancel()
	}
}

// TestServerInvariantsAcrossTerminationPaths captures the live server stream in
// the handler so the relations can be checked mid-call and after the end frame.
func TestServerInvariantsAcrossTerminationPaths(t *testing.T) {
	t.Parallel()
	type testCase struct {
		name    string
		handler func(ctx context.Context, captured chan<- *serverStream, stream connect.ServerStream) error
		drive   func(t *testing.T, call *rawCall)
		check   func(t *testing.T, state serverState)
	}
	capture := func(captured chan<- *serverStream, stream connect.ServerStream) (*serverStream, error) {
		s, ok := stream.(*serverStream)
		if !ok {
			return nil, errorf(connect.CodeInternal, "test stream type %T", stream)
		}
		captured <- s
		return s, nil
	}
	cases := []testCase{
		{
			name: "handler returns nil after the request direction ends",
			handler: func(_ context.Context, captured chan<- *serverStream, stream connect.ServerStream) error {
				s, err := capture(captured, stream)
				if err != nil {
					return err
				}
				for {
					var msg wrapperspb.StringValue
					if recvErr := stream.Receive(&msg); recvErr != nil {
						if errors.Is(recvErr, io.EOF) {
							checkServerInvariants(t, s, "at the end of the request direction")
							return nil
						}
						return recvErr
					}
				}
			},
			drive: func(t *testing.T, call *rawCall) {
				t.Helper()
				call.open(nil, nil)
				call.expect(frameReady)
				call.closeSend()
				endErr, _ := call.expectEnd()
				if endErr != nil {
					t.Errorf("end error = %v, want a clean end", endErr)
				}
			},
			check: func(t *testing.T, state serverState) {
				t.Helper()
				if !state.rxEOF {
					t.Errorf("rxEOF = false after close-send")
				}
				if !state.endSent {
					t.Errorf("endSent = false after the end frame")
				}
			},
		},
		{
			name: "client cancel withholds the end frame",
			handler: func(ctx context.Context, captured chan<- *serverStream, stream connect.ServerStream) error {
				s, err := capture(captured, stream)
				if err != nil {
					return err
				}
				<-ctx.Done()
				checkServerInvariants(t, s, "after the peer canceled")
				return ctx.Err()
			},
			drive: func(t *testing.T, call *rawCall) {
				t.Helper()
				call.open(nil, nil)
				call.expect(frameReady)
				call.cancel()
				call.expectSilence()
			},
			check: func(t *testing.T, state serverState) {
				t.Helper()
				if !state.aborted || !state.terminating {
					t.Errorf("aborted=%t terminating=%t, want a recorded peer cancel",
						state.aborted, state.terminating)
				}
				if state.endSent {
					t.Errorf("endSent = true after a peer cancel")
				}
			},
		},
		{
			name: "protocol error ends the call once",
			handler: func(ctx context.Context, captured chan<- *serverStream, stream connect.ServerStream) error {
				s, err := capture(captured, stream)
				if err != nil {
					return err
				}
				<-ctx.Done()
				checkServerInvariants(t, s, "after the protocol error")
				return ctx.Err()
			},
			drive: func(t *testing.T, call *rawCall) {
				t.Helper()
				call.open(nil, nil)
				call.expect(frameReady)
				call.publish(call.reqInbox, "", map[string][]string{
					headerFrame: {frameReady.String()},
				}, nil)
				endErr, _ := call.expectEnd()
				natstest.RequireCode(t, endErr, connect.CodeInternal)
			},
			check: func(t *testing.T, state serverState) {
				t.Helper()
				if !state.terminating {
					t.Errorf("terminating = false after a protocol error")
				}
				if !state.endSent {
					t.Errorf("endSent = false after the protocol error end frame")
				}
			},
		},
		{
			name: "client deadline ends the call",
			handler: func(ctx context.Context, captured chan<- *serverStream, stream connect.ServerStream) error {
				s, err := capture(captured, stream)
				if err != nil {
					return err
				}
				<-ctx.Done()
				checkServerInvariants(t, s, "after the deadline")
				return ctx.Err()
			},
			drive: func(t *testing.T, call *rawCall) {
				t.Helper()
				call.open(nil, func(headers map[string][]string) {
					setHeaderInt(headers, headerTimeoutMs, 150)
				})
				call.expect(frameReady)
				endErr, _ := call.expectEnd()
				natstest.RequireCode(t, endErr, connect.CodeDeadlineExceeded)
			},
			check: func(t *testing.T, state serverState) {
				t.Helper()
				if !state.endSent {
					t.Errorf("endSent = false after the deadline end frame")
				}
			},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			captured := make(chan *serverStream, 1)
			call := newMatrixServer(t, func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
				return testCase.handler(ctx, captured, stream)
			})
			testCase.drive(t, call)
			var stream *serverStream
			select {
			case stream = <-captured:
			case <-time.After(5 * time.Second):
				t.Fatal("the handler never reported its stream")
			}
			checkServerInvariants(t, stream, "after the call ended")
			testCase.check(t, sampleServer(stream))
		})
	}
}

// TestServerInvariantsWhenDrainingRequests pins the queue accounting while the
// handler consumes messages: every pop moves dequeued with the queue, and the
// credit never runs ahead of what was handed to the application.
func TestServerInvariantsWhenDrainingRequests(t *testing.T) {
	t.Parallel()
	captured := make(chan *serverStream, 1)
	var samples atomic.Int32
	call := newMatrixServer(t, func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
		s, ok := stream.(*serverStream)
		if !ok {
			return errorf(connect.CodeInternal, "test stream type %T", stream)
		}
		captured <- s
		for {
			var msg wrapperspb.StringValue
			err := stream.Receive(&msg)
			checkServerInvariants(t, s, "after each Receive")
			samples.Add(1)
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return err
			}
		}
	})
	call.open(&wrapperspb.StringValue{Value: "one"}, nil)
	call.expect(frameReady)
	call.send(&wrapperspb.StringValue{Value: "two"})
	call.closeSend()
	endErr, _ := call.expectEnd()
	if endErr != nil {
		t.Fatalf("end error = %v, want a clean end", endErr)
	}
	stream := <-captured
	checkServerInvariants(t, stream, "after draining the request direction")
	if got := samples.Load(); got != 3 {
		t.Errorf("Receive samples = %d, want 3 (two messages and the end)", got)
	}
	if state := sampleServer(stream); state.pending != 0 || state.pendingBytes != 0 {
		t.Errorf("pending = %d, bytes = %d, want an empty queue after the drain",
			state.pending, state.pendingBytes)
	}
}

// canceledContextCodec delegates to the binary proto codec but rejects the
// decode once its context is canceled. Codecs are allowed to observe
// cancellation, so the client must not cancel the call context while responses
// that arrived before a clean end are still queued for Receive.
type canceledContextCodec struct {
	connect.Codec
}

func (c canceledContextCodec) Name() string { return "cancel-aware" }

func (c canceledContextCodec) UnmarshalRead(ctx context.Context, src io.Reader, msg any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.Codec.UnmarshalRead(ctx, src, msg)
}

// TestClientCleanEndDrainsQueuedResponsesWithCancelAwareCodec pins the contract
// of clientStream.cleanup: a peer end stops the reader, but it must not cancel
// the context that Receive still needs to decode the messages queued before the
// end. A codec that honors cancellation turns the old ordering into
// CodeInvalidArgument instead of delivering an already received response.
func TestClientCleanEndDrainsQueuedResponsesWithCancelAwareCodec(t *testing.T) {
	t.Parallel()
	codec := canceledContextCodec{Codec: connectproto.NewBinaryCodec()}
	stream, conn, _ := newInvariantClientStream(
		context.Background(), t,
		WithCodecs(codec),
		WithSendCodec(codec.Name()),
	)
	absorbOpen(t, conn, stream)
	// ready must echo the codec the client opened with, so it cannot use the
	// helper that hardcodes proto.
	publishMatrixFrame(t, conn, stream.respInbox, frameReady, func(headers map[string][]string) {
		setHeaderInt(headers, headerProtocolVersion, protocolVersion)
		setHeader(headers, headerCodec, codec.Name())
		setHeader(headers, headerContentEncoding, encodingIdentity)
		setHeaderInt(headers, headerWindow, 16)
		setHeader(headers, headerRequestSubject, nats.NewInbox()+".srv.req")
	}, nil)
	eventually(t, 5*time.Second, "ready", func() bool {
		return sampleClient(stream).ready
	})
	publishMatrixFrame(t, conn, stream.respInbox, frameMsg, func(headers map[string][]string) {
		setHeaderInt(headers, headerSeq, 1)
	}, marshalString(t, &wrapperspb.StringValue{Value: "queued"}))
	publishMatrixFrame(t, conn, stream.respInbox, frameEnd, nil, nil)
	eventually(t, 5*time.Second, "the end frame to terminate the stream", func() bool {
		return sampleClient(stream).terminal
	})

	var got wrapperspb.StringValue
	if err := stream.Receive(&got); err != nil {
		t.Fatalf("Receive after a clean end: %v", err)
	}
	if got.Value != "queued" {
		t.Fatalf("response = %q, want queued", got.Value)
	}
	if err := stream.Receive(&got); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive at the drained end = %v, want io.EOF", err)
	}
}
