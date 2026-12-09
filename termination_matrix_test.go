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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// The termination rules are exercised piecemeal by the shutdown, close,
// deadline, and cancellation tests. This file pins them as one matrix over the
// four stream types and the five ways a locally-created call ends:
//
//   - the caller observes the documented code, and a frame stream repeats it
//     on a second Receive;
//   - each side reports StreamStarted and StreamEnded exactly once, and the
//     client's StreamEnded code matches the caller's error;
//   - the handler stops when (and only when) the peer can tell it to;
//   - after Service.Shutdown and Transport.Close every registry is empty:
//     unary calls, frame streams, cancellation routes, pool routes, and
//     subscriptions.
//
// The server's own terminal code is asserted as a set where two outcomes are
// legitimate. A client deadline publishes a best-effort cancel when the local
// timer fires, while the server runs the same deadline off its own, slightly
// later timer, so the handler can end as DeadlineExceeded or as a peer cancel.
//
// The matrix also records the one deliberate gap (protocol.md §13.3): when the
// client's connection dies, a single-message unary call has no per-call channel
// to tell the service, so its handler runs until the deadline it was given or
// until Service.Shutdown. The frame path publishes cancel while the connection
// is still there; once it is gone the publish is best-effort and lost.

// terminationDeadline is the client budget for the deadline cell. The call is
// established in milliseconds, so this leaves most of it to the call itself
// while keeping the matrix fast.
const terminationDeadline = 600 * time.Millisecond

// terminationSignals reports the handler's start and exit. done closes once.
type terminationSignals struct {
	started   chan struct{}
	done      chan struct{}
	startOnce sync.Once
	doneOnce  sync.Once
}

func newTerminationSignals() *terminationSignals {
	return &terminationSignals{
		started: make(chan struct{}),
		done:    make(chan struct{}),
	}
}

func (s *terminationSignals) markStarted() {
	s.startOnce.Do(func() { close(s.started) })
}

func (s *terminationSignals) markDone() {
	s.doneOnce.Do(func() { close(s.done) })
}

func channelClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// terminationHarness is one in-process NATS server with independent service and
// client connections, so closing the client cannot be mistaken for closing the
// service.
type terminationHarness struct {
	t          *testing.T
	streamType connect.StreamType
	service    *Service
	transport  *Transport
	clientConn *nats.Conn
	client     *connect.Client
	sig        *terminationSignals

	serverStarted atomic.Int32
	serverEnded   atomic.Int32
	clientStarted atomic.Int32
	clientEnded   atomic.Int32
	clientReady   atomic.Int32
	serverCode    atomic.Int32
	clientCode    atomic.Int32
}

func startTerminationHarness(t *testing.T, streamType connect.StreamType) *terminationHarness {
	t.Helper()
	h := &terminationHarness{
		t:          t,
		streamType: streamType,
		sig:        newTerminationSignals(),
	}
	rpc := connect.NewServer()
	rpc.Register(h.method())
	h.service, h.transport, _, h.clientConn = startServicePoolPair(t, rpc, WithMetrics(h.metrics()))
	h.client = connect.NewClient(h.transport)
	return h
}

// metrics assigns each callback to the side that emitted it. The options are
// shared by Mount and NewTransport, so StreamMetrics.Server is the only
// discriminator.
func (h *terminationHarness) metrics() Metrics {
	return Metrics{
		StreamStarted: func(info StreamMetrics) {
			if info.Server {
				h.serverStarted.Add(1)
				return
			}
			h.clientStarted.Add(1)
		},
		StreamReady: func(info StreamMetrics, _ time.Duration) {
			if !info.Server {
				h.clientReady.Add(1)
			}
		},
		// The code is stored before the counter is bumped: the counter is the
		// release marker the assertions wait on, so a reader that sees it must
		// also see the code. Bumping first leaves a window where the test reads
		// the zero value and reports code_0 for a call that ended with an error.
		StreamEnded: func(info StreamMetrics, err *connect.Error) {
			code := int32(connect.CodeOf(err))
			if info.Server {
				h.serverCode.Store(code)
				h.serverEnded.Add(1)
				return
			}
			h.clientCode.Store(code)
			h.clientEnded.Add(1)
		},
	}
}

func (h *terminationHarness) spec() connect.Spec {
	switch h.streamType {
	case connect.StreamTypeUnary:
		return testSpec()
	case connect.StreamTypeClient:
		return clientStreamSpec()
	case connect.StreamTypeServer:
		return serverStreamSpec()
	default:
		return bidiSpec()
	}
}

// method drains the one request a client-sending stream carries and then blocks
// until the call context ends. A unary handler that sends nothing is exactly
// what the abnormal matrix needs: the call stays in flight.
func (h *terminationHarness) method() connect.Method {
	spec := h.spec()
	return connect.Method{
		Spec: spec,
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			h.sig.markStarted()
			defer h.sig.markDone()
			switch spec.StreamType {
			case connect.StreamTypeUnary:
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
			case connect.StreamTypeClient, connect.StreamTypeBidi:
				var req wrapperspb.Int32Value
				if err := stream.Receive(&req); err != nil {
					return err
				}
			}
			<-ctx.Done()
			return ctx.Err()
		},
	}
}

// terminationCall hides the difference between a unary call (one function
// returning the status) and a frame stream (Receive until the terminal error).
type terminationCall struct {
	finish func() error
	again  func() error // nil for unary, which has no second Receive
}

func (h *terminationHarness) open(ctx context.Context) terminationCall {
	h.t.Helper()
	if h.streamType == connect.StreamTypeUnary {
		results := make(chan error, 1)
		go func() {
			var out wrapperspb.StringValue
			results <- h.client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "terminate"}, &out)
		}()
		return terminationCall{finish: func() error { return <-results }}
	}

	stream, err := h.transport.NewClientStream(ctx, h.spec())
	if err != nil {
		h.t.Fatalf("NewClientStream: %v", err)
	}
	h.t.Cleanup(func() { _ = stream.Close() })
	receive := func() error {
		var out wrapperspb.Int32Value
		return stream.Receive(&out)
	}
	if h.streamType == connect.StreamTypeServer {
		// A server stream opens on the first Receive, so start it here: it is
		// both the handshake and the call's terminal wait.
		results := make(chan error, 1)
		go func() { results <- receive() }()
		return terminationCall{finish: func() error { return <-results }, again: receive}
	}
	if err := stream.Send(&wrapperspb.Int32Value{Value: 1}); err != nil {
		h.t.Fatalf("Send: %v", err)
	}
	return terminationCall{finish: receive, again: receive}
}

// awaitEstablished waits until the call has both sides committed to it: the
// handler is running and the client has finished its part of the handshake.
// Aborting before the client accepted ready would not publish cancel, which
// would change what the matrix is asserting.
func (h *terminationHarness) awaitEstablished(ctx context.Context) {
	h.t.Helper()
	eventually(h.t, 5*time.Second, "the server to start the handler", func() bool {
		return channelClosed(h.sig.started)
	})
	if h.streamType == connect.StreamTypeUnary {
		eventually(h.t, 5*time.Second, "the request to be published", h.unarySent)
	} else {
		eventually(h.t, 5*time.Second, "the client ready handshake", func() bool {
			return h.clientReady.Load() == 1
		})
	}
	eventually(h.t, 5*time.Second, "the call to be registered", func() bool {
		return transportLiveStreams(h.transport) == 1
	})
	if err := ctx.Err(); err != nil {
		h.t.Fatalf("call context ended before the call was established: %v", err)
	}
}

// unarySent reports whether the single request has reached the wire. Send sets
// the flag just after Publish returns, so waiting for the handler alone would
// still leave a window where abort cannot find a request to cancel.
func (h *terminationHarness) unarySent() bool {
	h.transport.mu.Lock()
	calls := make([]clientCall, 0, len(h.transport.streams))
	for _, call := range h.transport.streams {
		calls = append(calls, call)
	}
	h.transport.mu.Unlock()
	for _, call := range calls {
		unary, ok := call.(*unaryCall)
		if !ok {
			continue
		}
		unary.mu.Lock()
		sent := unary.sent
		unary.mu.Unlock()
		if sent {
			return true
		}
	}
	return false
}

type terminationCause struct {
	name string
	// wantClient is the code the caller and the client's StreamEnded must see.
	wantClient connect.Code
	// wantServer lists the codes the service may report. More than one entry
	// documents a legitimate race, not an unknown outcome.
	wantServer []connect.Code
	// peerNotified reports whether the handler must stop from the cause alone,
	// before Service.Shutdown runs.
	peerNotified bool
	newContext   func() (context.Context, context.CancelFunc)
	apply        func(h *terminationHarness, cancel context.CancelFunc)
}

func terminationCauses() []terminationCause {
	background := func() (context.Context, context.CancelFunc) {
		return context.WithCancel(context.Background())
	}
	return []terminationCause{
		{
			name:         "deadline",
			wantClient:   connect.CodeDeadlineExceeded,
			wantServer:   []connect.Code{connect.CodeDeadlineExceeded, connect.CodeCanceled},
			peerNotified: true,
			newContext: func() (context.Context, context.CancelFunc) {
				return context.WithTimeout(context.Background(), terminationDeadline)
			},
			apply: func(*terminationHarness, context.CancelFunc) {},
		},
		{
			name:         "cancel",
			wantClient:   connect.CodeCanceled,
			wantServer:   []connect.Code{connect.CodeCanceled},
			peerNotified: true,
			newContext:   background,
			apply:        func(_ *terminationHarness, cancel context.CancelFunc) { cancel() },
		},
		{
			name:       "connection_close",
			wantClient: connect.CodeUnavailable,
			wantServer: []connect.Code{connect.CodeUnavailable},
			// The service has no per-call channel once the client connection
			// is gone; only Shutdown can end the handler.
			peerNotified: false,
			newContext:   background,
			apply: func(h *terminationHarness, _ context.CancelFunc) {
				h.clientConn.Close()
			},
		},
		{
			name:         "service_shutdown",
			wantClient:   connect.CodeUnavailable,
			wantServer:   []connect.Code{connect.CodeUnavailable},
			peerNotified: true,
			newContext:   background,
			apply: func(h *terminationHarness, _ context.CancelFunc) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := h.service.Shutdown(ctx); err != nil {
					h.t.Errorf("Service.Shutdown: %v", err)
				}
			},
		},
		{
			name:         "transport_close",
			wantClient:   connect.CodeCanceled,
			wantServer:   []connect.Code{connect.CodeCanceled},
			peerNotified: true,
			newContext:   background,
			apply: func(h *terminationHarness, _ context.CancelFunc) {
				if err := h.transport.Close(); err != nil {
					h.t.Errorf("Transport.Close: %v", err)
				}
			},
		},
	}
}

func (h *terminationHarness) exercise(cause terminationCause) {
	h.t.Helper()
	ctx, cancel := cause.newContext()
	call := h.open(ctx)
	h.awaitEstablished(ctx)

	cause.apply(h, cancel)
	err := call.finish()
	cancel()

	natstest.RequireCode(h.t, err, cause.wantClient)
	if call.again != nil {
		if again := call.again(); connect.CodeOf(again) != cause.wantClient {
			h.t.Fatalf("second Receive = %v, want code %v", again, cause.wantClient)
		}
	}

	eventually(h.t, 5*time.Second, "the client StreamEnded callback", func() bool {
		return h.clientEnded.Load() == 1
	})
	if got := connect.Code(h.clientCode.Load()); got != cause.wantClient {
		h.t.Fatalf("client StreamEnded code = %v, want %v", got, cause.wantClient)
	}
	if got := h.clientStarted.Load(); got != 1 {
		h.t.Fatalf("client StreamStarted count = %d, want 1", got)
	}
	if got := h.serverStarted.Load(); got != 1 {
		h.t.Fatalf("server StreamStarted count = %d, want 1", got)
	}

	if cause.peerNotified {
		eventually(h.t, 5*time.Second, "the handler to stop without Shutdown", func() bool {
			return channelClosed(h.sig.done)
		})
	} else if channelClosed(h.sig.done) {
		h.t.Fatal("the handler stopped although a closed client connection cannot notify it")
	}

	h.shutdownAndDrain()
	h.assertServerCode(cause.wantServer)
}

// shutdownAndDrain ends the service and the transport, then waits until every
// registry the two sides own is empty. Both are idempotent, so a cause that
// already ran them is covered too.
func (h *terminationHarness) shutdownAndDrain() {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.service.Shutdown(ctx); err != nil {
		h.t.Fatalf("Service.Shutdown: %v", err)
	}
	if err := h.transport.Close(); err != nil {
		h.t.Fatalf("Transport.Close: %v", err)
	}

	eventually(h.t, 5*time.Second, "the handler to stop", func() bool {
		return channelClosed(h.sig.done)
	})
	eventually(h.t, 5*time.Second, "the server StreamEnded callback", func() bool {
		return h.serverEnded.Load() == 1
	})
	if got := h.serverEnded.Load(); got != 1 {
		h.t.Fatalf("server StreamEnded count = %d, want 1", got)
	}

	eventually(h.t, 5*time.Second, "the service registries to drain", func() bool {
		h.service.mu.Lock()
		live := h.service.unaryLive + len(h.service.streams)
		h.service.mu.Unlock()
		return live == 0 &&
			syncMapLen(&h.service.cancelRoutes) == 0 &&
			syncMapLen(&h.service.poolRoutes) == 0
	})
	eventually(h.t, 5*time.Second, "the transport registries to drain", func() bool {
		h.transport.mu.Lock()
		live := len(h.transport.streams) + h.transport.pending
		h.transport.mu.Unlock()
		return live == 0 && syncMapLen(&h.transport.routes) == 0
	})
	if got := h.service.SubscriptionCount(); got != 0 {
		h.t.Fatalf("service subscriptions after drain = %d, want 0", got)
	}
	if got := h.transport.SubscriptionCount(); got != 0 {
		h.t.Fatalf("transport subscriptions after drain = %d, want 0", got)
	}
}

func (h *terminationHarness) assertServerCode(acceptable []connect.Code) {
	h.t.Helper()
	got := connect.Code(h.serverCode.Load())
	for _, want := range acceptable {
		if got == want {
			return
		}
	}
	h.t.Fatalf("server StreamEnded code = %v, want one of %v", got, acceptable)
}

func transportLiveStreams(t *Transport) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.streams)
}

func syncMapLen(m *sync.Map) int {
	count := 0
	m.Range(func(_, _ any) bool {
		count++
		return true
	})
	return count
}

// TestTerminationMatrix runs every stream type through every way a call ends
// locally and applies the same invariants in each cell. Cells are not parallel:
// the deadline cell needs a quiet setup window, and each cell owns a fresh
// in-process broker.
func TestTerminationMatrix(t *testing.T) {
	streamTypes := []struct {
		name       string
		streamType connect.StreamType
	}{
		{name: "unary", streamType: connect.StreamTypeUnary},
		{name: "client_stream", streamType: connect.StreamTypeClient},
		{name: "server_stream", streamType: connect.StreamTypeServer},
		{name: "bidi", streamType: connect.StreamTypeBidi},
	}
	for _, streamType := range streamTypes {
		for _, cause := range terminationCauses() {
			t.Run(streamType.name+"/"+cause.name, func(t *testing.T) {
				h := startTerminationHarness(t, streamType.streamType)
				h.exercise(cause)
			})
		}
	}
}
